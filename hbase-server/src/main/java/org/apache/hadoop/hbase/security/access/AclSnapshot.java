/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hbase.security.access;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.hbase.util.Pair;
import org.apache.yetus.audience.InterfaceAudience;

import org.apache.hbase.thirdparty.com.google.common.collect.ArrayListMultimap;
import org.apache.hbase.thirdparty.com.google.common.collect.ImmutableMap;
import org.apache.hbase.thirdparty.com.google.common.collect.ImmutableSet;
import org.apache.hbase.thirdparty.com.google.common.collect.ListMultimap;

/**
 * An immutable ACL snapshot: the materialized permission state of the global, namespace and table
 * scopes of {@code hbase:acl} at one point in time. Every update produces a new snapshot, so
 * readers always see one consistent state, a batch of entry updates included, and never block on
 * writers. ACL changes are rare, rebuilding the affected scope on each change is cheap.
 * <p>
 * The moving parts around this class:
 * <ul>
 * <li>{@link EntryUpdate} is the in-memory form of one ACL change: the replacement of a single
 * entry (one {@code hbase:acl} row), or its deletion. The wire form is {@code AclEntryUpdate}.</li>
 * <li>{@link AclChangeSet} is a batch of those wire form updates to broadcast to the region
 * servers, with the master assigned timestamp it was built from.</li>
 * <li>This class is the state they are applied to: {@link #applyEntryUpdates} applies the entry
 * changes on top of a snapshot, {@link #of} materializes a whole {@code hbase:acl} read (the base a
 * full change set replaces to).</li>
 * </ul>
 * The process side ACL holder ({@link AclManager} on the master, {@code AclStore} on a region
 * server) owns the current snapshot through an {@link AclView} and publishes changes under its
 * update lock; {@link AuthManager} pins one snapshot per authorization decision.
 * </p>
 */
@InterfaceAudience.Private
public final class AclSnapshot {

  /**
   * Replacement of a single ACL entry, or its deletion: the in-memory form of the wire type
   * {@code AclEntryUpdate}. The entry name encoding is the row key of {@code hbase:acl}: table name
   * bytes, {@code @} prefixed namespace name, or {@link PermissionStorage#ACL_GLOBAL_NAME} for the
   * global scope.
   */
  public static final class EntryUpdate {
    private final byte[] entry;
    private final List<UserPermission> userPerms;
    private final boolean deleted;
    private final long ts;

    private EntryUpdate(byte[] entry, List<UserPermission> userPerms, boolean deleted, long ts) {
      this.entry = entry;
      this.userPerms = userPerms;
      this.deleted = deleted;
      this.ts = ts;
    }

    /** Update the UserPermission for this entry. */
    public static EntryUpdate update(byte[] entry, UserPermission perm, long ts) {
      return new EntryUpdate(entry, Collections.singletonList(perm), false, ts);
    }

    /** Marks the entry as removed. */
    public static EntryUpdate delete(byte[] entry, long ts) {
      return new EntryUpdate(entry, Collections.emptyList(), true, ts);
    }

    /** Remove the given UserPermissions for the given entry */
    public static EntryUpdate delete(byte[] entry, List<UserPermission> perms, long ts) {
      return new EntryUpdate(entry, perms, true, ts);
    }

    public byte[] getEntry() {
      return entry;
    }

    public List<UserPermission> getPermissions() {
      return userPerms;
    }

    public boolean isDeleted() {
      return deleted;
    }
  }

  private static final AclSnapshot EMPTY =
    new AclSnapshot(ImmutableMap.of(), ImmutableMap.of(), ImmutableMap.of());
  /**
   * user -> global permission and timestamp
   */
  private final Map<String, Pair<GlobalPermission, Long>> globalCache;

  /**
   * namespace -> user -> namespace permission and timestamp
   */
  private final Map<String, Map<String, Pair<NamespacePermission, Long>>> namespaceCache;

  /**
   * table name -> user -> table permission and timestamp, a user could have multiple table
   * permissions since we allow family/qual level permission.
   */
  private final Map<TableName, Map<String, Map<TablePermission, Long>>> tableCache;

  private AclSnapshot(Map<String, Pair<GlobalPermission, Long>> globalCache,
    Map<String, Map<String, Pair<NamespacePermission, Long>>> namespaceCache,
    Map<TableName, Map<String, Map<TablePermission, Long>>> tableCache) {
    this.globalCache = globalCache;
    this.namespaceCache = namespaceCache;
    this.tableCache = tableCache;
  }

  /** The empty snapshot, e.g. before the master has loaded {@code hbase:acl}. */
  public static AclSnapshot empty() {
    return EMPTY;
  }

  private void applyGlobalEntryUpdate(EntryUpdate update,
    Map<String, Pair<GlobalPermission, Long>> global) {
    if (update.isDeleted()) {
      // removing the whole global entry is not a valid operation
      assert !update.userPerms.isEmpty();
      for (UserPermission userPerm : update.userPerms) {
        // Here we are safe to remove the user completely, if we only revoke partial actions, we
        // will generate a new permission to replace the old one, instead of generating a delete.
        // Please see the logic in PermissionStorage for more details.
        global.computeIfPresent(userPerm.getUser(), (user, oldPermAndTs) -> {
          // only apply when update ts is greater
          if (oldPermAndTs.getSecond().longValue() < update.ts) {
            // TODO: do we need place holder here?
            return null;
          }
          return oldPermAndTs;
        });
      }
    } else {
      assert !update.userPerms.isEmpty();
      for (UserPermission userPerm : update.userPerms) {
        global.compute(userPerm.getUser(), (user, oldPermAndTs) -> {
          if (oldPermAndTs == null || oldPermAndTs.getSecond().longValue() < update.ts) {
            return Pair.newPair((GlobalPermission) userPerm.getPermission(), update.ts);
          }
          return oldPermAndTs;
        });
      }
    }
  }

  private void applyNamespaceEntryUpdate(EntryUpdate update,
    Map<String, Map<String, Pair<NamespacePermission, Long>>> ns) {
    String nsName = Bytes.toString(PermissionStorage.fromNamespaceEntry(update.entry));
    if (update.isDeleted()) {
      if (update.userPerms.isEmpty()) {
        Map<String, Pair<NamespacePermission, Long>> userPerms = ns.get(nsName);
        if (userPerms == null) {
          return;
        }
        // remove all perms which have less timestamp
        Iterator<Map.Entry<String, Pair<NamespacePermission, Long>>> iter =
          userPerms.entrySet().iterator();
        while (iter.hasNext()) {
          if (iter.next().getValue().getSecond().longValue() < update.ts) {
            iter.remove();
          }
        }
        // remove if all perms have been removed
        if (userPerms.isEmpty()) {
          ns.remove(nsName);
        }
      } else {
        Map<String, Pair<NamespacePermission, Long>> userPerms = ns.get(nsName);
        if (userPerms == null) {
          return;
        }
        for (UserPermission userPerm : update.userPerms) {
          // For namespace, it is also safe to remove the user permission completely, the reason is
          // the same to the above global permission
          userPerms.computeIfPresent(userPerm.getUser(), (user, oldPermAndTs) -> {
            // only apply when update ts is greater
            if (oldPermAndTs.getSecond().longValue() < update.ts) {
              // TODO: do we need place holder here?
              return null;
            }
            return oldPermAndTs;
          });
        }
      }
    } else {
      assert !update.userPerms.isEmpty();
      for (UserPermission userPerm : update.userPerms) {
        Map<String, Pair<NamespacePermission, Long>> userPerms =
          ns.computeIfAbsent(nsName, k -> new HashMap<>());
        userPerms.compute(userPerm.getUser(), (user, oldPermAndTs) -> {
          if (oldPermAndTs == null || oldPermAndTs.getSecond().longValue() < update.ts) {
            return Pair.newPair((NamespacePermission) userPerm.getPermission(), update.ts);
          }
          return oldPermAndTs;
        });
      }
    }
  }

  private void removeTable(Map<TableName, Map<String, Map<TablePermission, Long>>> table,
    TableName tableName, long ts) {
    Map<String, Map<TablePermission, Long>> userPerms = table.get(tableName);
    if (userPerms == null) {
      return;
    }
    Iterator<Map.Entry<String, Map<TablePermission, Long>>> userPermsIter =
      userPerms.entrySet().iterator();
    while (userPermsIter.hasNext()) {
      Map<TablePermission, Long> tablePerms = userPermsIter.next().getValue();
      Iterator<Map.Entry<TablePermission, Long>> iter = tablePerms.entrySet().iterator();
      while (iter.hasNext()) {
        if (iter.next().getValue().longValue() < ts) {
          iter.remove();
        }
      }
      if (tablePerms.isEmpty()) {
        userPermsIter.remove();
      }
    }
    if (userPerms.isEmpty()) {
      table.remove(tableName);
    }
  }

  private void removeUserTablePermission(Map<String, Map<TablePermission, Long>> userPerms,
    UserPermission userPerm, long ts) {
    Map<TablePermission, Long> userTablePerms = userPerms.get(userPerm.getUser());
    if (userTablePerms == null) {
      return;
    }
    Iterator<Map.Entry<TablePermission, Long>> iter = userTablePerms.entrySet().iterator();
    TablePermission toRemove = (TablePermission) userPerm.getPermission();
    while (iter.hasNext()) {
      Map.Entry<TablePermission, Long> tablePermAndTs = iter.next();
      if (
        tablePermAndTs.getKey().equalsExceptActions(toRemove)
          && tablePermAndTs.getValue().longValue() < ts
      ) {
        iter.remove();
      }
    }
    if (userTablePerms.isEmpty()) {
      userPerms.remove(userPerm.getUser());
    }
  }

  private void addUserTablePermission(Map<TableName, Map<String, Map<TablePermission, Long>>> table,
    TableName tableName, UserPermission userPerm, long ts) {
    Map<TablePermission, Long> map = table.computeIfAbsent(tableName, k -> new HashMap<>())
      .computeIfAbsent(userPerm.getUser(), k -> new HashMap<>());
    Iterator<Map.Entry<TablePermission, Long>> iter = map.entrySet().iterator();
    TablePermission toAdd = (TablePermission) userPerm.getPermission();
    while (iter.hasNext()) {
      Map.Entry<TablePermission, Long> entry = iter.next();
      if (entry.getKey().equalsExceptActions(toAdd)) {
        if (entry.getValue().longValue() < ts) {
          iter.remove();
          break;
        } else {
          return;
        }
      }
    }
    map.put(toAdd, ts);
  }

  private void applyTableEntryUpdate(EntryUpdate update,
    Map<TableName, Map<String, Map<TablePermission, Long>>> table) {
    TableName tableName = TableName.valueOf(update.entry);
    if (update.isDeleted()) {
      if (update.userPerms.isEmpty()) {
        removeTable(table, tableName, update.ts);
      } else {
        Map<String, Map<TablePermission, Long>> userPerms = table.get(tableName);
        if (userPerms == null) {
          return;
        }
        for (UserPermission userPerm : update.userPerms) {
          removeUserTablePermission(userPerms, userPerm, update.ts);
        }
      }
    } else {
      assert !update.userPerms.isEmpty();
      for (UserPermission userPerm : update.userPerms) {
        addUserTablePermission(table, tableName, userPerm, update.ts);
      }
    }
  }

  private Map<String, Pair<GlobalPermission, Long>> getMutableGlobalCache() {
    return new HashMap<>(globalCache);
  }

  private Map<String, Map<String, Pair<NamespacePermission, Long>>> getMutableNamespaceCache() {
    Map<String, Map<String, Pair<NamespacePermission, Long>>> map = new HashMap<>();
    namespaceCache.forEach((ns, entry) -> map.put(ns, new HashMap<>(entry)));
    return map;
  }

  private Map<TableName, Map<String, Map<TablePermission, Long>>> getMutableTableCache() {
    Map<TableName, Map<String, Map<TablePermission, Long>>> map = new HashMap<>();
    tableCache.forEach((tn, entry) -> {
      Map<String, Map<TablePermission, Long>> copiedEntry = new HashMap<>();
      entry.forEach((user, perms) -> copiedEntry.put(user, new HashMap<>(perms)));
      map.put(tn, copiedEntry);
    });
    return map;
  }

  private Map<String, Pair<GlobalPermission, Long>>
    toImmutableGlobalCache(Map<String, Pair<GlobalPermission, Long>> globalCache) {
    return ImmutableMap.copyOf(globalCache);
  }

  private Map<String, Map<String, Pair<NamespacePermission, Long>>> toImmutableNamespaceCache(
    Map<String, Map<String, Pair<NamespacePermission, Long>>> namespaceCache) {
    ImmutableMap.Builder<String, Map<String, Pair<NamespacePermission, Long>>> builder =
      ImmutableMap.builderWithExpectedSize(namespaceCache.size());
    namespaceCache.forEach((ns, entry) -> builder.put(ns, ImmutableMap.copyOf(entry)));
    return builder.build();
  }

  private Map<TableName, Map<String, Map<TablePermission, Long>>>
    toImmutableTableCache(Map<TableName, Map<String, Map<TablePermission, Long>>> tableCache) {
    ImmutableMap.Builder<TableName, Map<String, Map<TablePermission, Long>>> builder =
      ImmutableMap.builderWithExpectedSize(tableCache.size());
    tableCache.forEach((tn, entry) -> {
      ImmutableMap.Builder<String, Map<TablePermission, Long>> entryBuilder =
        ImmutableMap.builderWithExpectedSize(entry.size());
      entry.forEach((user, perms) -> entryBuilder.put(user, ImmutableMap.copyOf(perms)));
      builder.put(tn, entryBuilder.build());
    });
    return builder.build();
  }

  public AclSnapshot applyEntryUpdates(List<EntryUpdate> updates) {
    Map<String, Pair<GlobalPermission, Long>> global = getMutableGlobalCache();
    Map<String, Map<String, Pair<NamespacePermission, Long>>> ns = getMutableNamespaceCache();
    Map<TableName, Map<String, Map<TablePermission, Long>>> table = getMutableTableCache();
    for (EntryUpdate update : updates) {
      if (PermissionStorage.isGlobalEntry(update.entry)) {
        applyGlobalEntryUpdate(update, global);
      } else if (PermissionStorage.isNamespaceEntry(update.entry)) {
        applyNamespaceEntryUpdate(update, ns);
      } else {
        applyTableEntryUpdate(update, table);
      }
    }
    return new AclSnapshot(toImmutableGlobalCache(global), toImmutableNamespaceCache(ns),
      toImmutableTableCache(table));
  }

  private static <T> void loadGlobalOrNamespace(ImmutableMap.Builder<String, Pair<T, Long>> builder,
    List<Pair<UserPermission, Long>> userPermAndTses) {
    userPermAndTses.forEach(userPermAndTs -> builder.put(userPermAndTs.getFirst().getUser(),
      Pair.newPair((T) userPermAndTs.getFirst().getPermission(), userPermAndTs.getSecond())));
  }

  public static AclSnapshot initialize(Connection conn) throws IOException {
    ImmutableMap.Builder<String, Pair<GlobalPermission, Long>> globalBuilder =
      ImmutableMap.builder();
    ImmutableMap.Builder<String, Map<String, Pair<NamespacePermission, Long>>> nsBuilder =
      ImmutableMap.builder();
    ImmutableMap.Builder<TableName, Map<String, Map<TablePermission, Long>>> tableBuilder =
      ImmutableMap.builder();
    PermissionStorage.loadAll(conn, (entryName, userPermAndTses) -> {
      if (PermissionStorage.isGlobalEntry(entryName)) {
        loadGlobalOrNamespace(globalBuilder, userPermAndTses);
      } else if (PermissionStorage.isNamespaceEntry(entryName)) {
        ImmutableMap.Builder<String, Pair<NamespacePermission, Long>> builder =
          ImmutableMap.builder();
        loadGlobalOrNamespace(builder, userPermAndTses);
        nsBuilder.put(Bytes.toString(PermissionStorage.fromNamespaceEntry(entryName)),
          builder.build());
      } else {
        // TODO:
      }
    });
    return new AclSnapshot(globalBuilder.build(), nsBuilder.build(), tableBuilder.build());
  }

  /**
   * The snapshot of a full {@code hbase:acl} content, the base a full change set replaces to: the
   * content is applied as entry replacements on the empty snapshot.
   * @param aclTableContent entry name to its permissions, see
   *                        {@link PermissionStorage#loadAllSnapshot}
   * @param ts              the timestamp of the new snapshot, see {@link #getTs()}
   */
  public static AclSnapshot of(Map<byte[], ListMultimap<String, UserPermission>> aclTableContent,
    long ts) {
    List<EntryUpdate> updates = new ArrayList<>(aclTableContent.size());
    for (Map.Entry<byte[], ListMultimap<String, UserPermission>> e : aclTableContent.entrySet()) {
      updates.add(EntryUpdate.replace(e.getKey(), e.getValue()));
    }
    return empty().applyEntryUpdates(updates, ts);
  }

  /** Entry name to its permissions, the immutable replacement of one scope. */
  private static <T extends Permission> Map<String, Set<T>>
    toPermissionSet(ListMultimap<String, T> perms) {
    ImmutableMap.Builder<String, Set<T>> builder = ImmutableMap.builder();
    for (String name : perms.keySet()) {
      builder.put(name, ImmutableSet.copyOf(perms.get(name)));
    }
    return builder.build();
  }

  private static <T extends Permission> ListMultimap<String, T>
    toPermissions(ListMultimap<String, UserPermission> userPerms) {
    ListMultimap<String, T> perms = ArrayListMultimap.create();
    for (Map.Entry<String, UserPermission> e : userPerms.entries()) {
      @SuppressWarnings("unchecked")
      T perm = (T) e.getValue().getPermission();
      perms.put(e.getKey(), perm);
    }
    return perms;
  }

  private static GlobalPermission toGlobalPermission(Permission permission) {
    if (permission instanceof GlobalPermission) {
      return (GlobalPermission) permission;
    }
    return new GlobalPermission(permission.getActions());
  }

  /**
   * Global-scope permission of the given user or group entry name.
   * @return the permission, or {@code null} when the entry has no global grant
   */
  public GlobalPermission getGlobalPermission(String entryName) {
    return globalCache.get(entryName);
  }

  /**
   * Namespace-scope permissions of the given user or group entry name.
   * @return the permissions, empty when the entry has no namespace grant
   */
  public Set<NamespacePermission> getNamespacePermissions(String namespace, String entryName) {
    Map<String, Set<NamespacePermission>> perms = namespaceCache.get(namespace);
    Set<NamespacePermission> entryPerms = perms != null ? perms.get(entryName) : null;
    return entryPerms != null ? entryPerms : Collections.emptySet();
  }

  /**
   * Table-scope permissions of the given user or group entry name.
   * @return the permissions, empty when the entry has no table grant
   */
  public Set<TablePermission> getTablePermissions(TableName table, String entryName) {
    Map<String, Set<TablePermission>> perms = tableCache.get(table);
    Set<TablePermission> entryPerms = perms != null ? perms.get(entryName) : null;
    return entryPerms != null ? entryPerms : Collections.emptySet();
  }
}

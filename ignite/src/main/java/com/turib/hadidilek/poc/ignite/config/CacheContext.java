package com.turib.hadidilek.poc.ignite.config;

import com.turib.hadidilek.poc.ignite.model.Person;
import jakarta.annotation.PostConstruct;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.cache.QueryEntity;
import org.apache.ignite.cache.QueryIndex;
import org.apache.ignite.cache.QueryIndexType;
import org.apache.ignite.cache.query.FieldsQueryCursor;
import org.apache.ignite.cache.query.Query;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.client.ClientCache;
import org.apache.ignite.client.ClientCacheConfiguration;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.configuration.CacheConfiguration;
import org.springframework.stereotype.Component;

import java.io.Serializable;
import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;

import static com.turib.hadidilek.poc.ignite.config.CacheContext.Cache.PERSON_SCAN;
import static com.turib.hadidilek.poc.ignite.config.CacheContext.Cache.PERSON_SQL;

@Slf4j
@Component
public class CacheContext {

  public interface CommonCache<K, V> {

    V get(K id);

    void put(K id, V binaryObject);

    QueryCursor<List<?>> query(Query qry);

    FieldsQueryCursor<List<?>> query(SqlFieldsQuery query);

    void clear();

    CommonCache withKeepBinary();
  }

  public class ThickToCommonCacheAdapter<K, V> implements CommonCache<K, V> {

    private IgniteCache<K, V> cache;

    public ThickToCommonCacheAdapter(IgniteCache<K, V> cache) {
      this.cache = cache;
    }

    @Override
    public V get(K id) {
      return cache.get(id);
    }

    @Override
    public void put(K key, V value) {
      cache.put(key, value);
    }

    @Override
    public QueryCursor<List<?>> query(Query query) {
      return cache.query(query);
    }

    @Override
    public FieldsQueryCursor<List<?>> query(SqlFieldsQuery query) {
      return cache.query(query);
    }

    @Override
    public void clear() {
      cache.clear();
    }

    @Override
    public CommonCache withKeepBinary() {
      cache = cache.withKeepBinary();
      return this;
    }
  }

  public class ThinToCommonCacheAdapter<K, V> implements CommonCache<K, V> {

    private ClientCache<K, V> cache;

    public ThinToCommonCacheAdapter(ClientCache<K, V> cache) {
      this.cache = cache;
    }

    @Override
    public V get(K id) {
      return cache.get(id);
    }

    @Override
    public void put(K key, V value) {
      cache.put(key, value);
    }

    @Override
    public QueryCursor<List<?>> query(Query query) {
      return cache.query(query);
    }

    @Override
    public FieldsQueryCursor<List<?>> query(SqlFieldsQuery query) {
      return cache.query(query);
    }

    @Override
    public void clear() {
      cache.clear();
    }

    @Override
    public CommonCache withKeepBinary() {
      cache = cache.withKeepBinary();
      return this;
    }
  }

  public enum Cache {
    PERSON_SCAN(null),
    PERSON_SQL(null);

    @Getter
    @Setter
    private CommonCache cache;

    Cache(CommonCache cache) {
      this.cache = cache;
    }
  }

  @Getter
  private final Ignite thickClient;

  @Getter
  private final IgniteClient thinClient;

  public CacheContext(Ignite thickClient, IgniteClient thinClient) {
    this.thickClient = thickClient;
    this.thinClient = thinClient;
  }

  @PostConstruct
  public void postConstruct() {
    resetAll();
  }

  public CommonCache<Integer, BinaryObject> getCachePersonScan() {
    return PERSON_SCAN.getCache();
  }

  public CommonCache<Integer, Person> getCachePersonSql() {
    return PERSON_SQL.getCache();
  }

  public void resetAll() {
    for (Cache cache : Cache.values()) {
      reset(cache);
    }
  }

  public void destroy(Cache cacheWrapper) {
    String cacheName = cacheWrapper.name();
    IgniteCache cache = thickClient.cache(cacheName);
    if (cache != null) {
      cache.destroy();
    }
  }

  public void reset(Cache cacheWrapper) {
    String cacheName = cacheWrapper.name();
    IgniteCache cache = thickClient.cache(cacheName);
    if (cache != null) {
      cache.destroy();
    }

    switch (cacheWrapper) {
      case PERSON_SCAN: {
        ClientCacheConfiguration cacheCfgForThinClient = buildCacheConfigForThinClient(cacheName);
        CacheConfiguration cacheCfg = new CacheConfiguration<>(cacheName).setStoreKeepBinary(true);
        PERSON_SCAN.setCache(new ThinToCommonCacheAdapter(thinClient.getOrCreateCache(cacheCfgForThinClient).withKeepBinary()));
        break;
      }

      case PERSON_SQL: {
        ClientCacheConfiguration cacheCfgForThinClient = buildCacheConfigForThinClientForSql(cacheName);
        var cacheCfgByAnnotation = buildCacheConfigByAnnotationForSql(cacheName);
        var cacheCfgProgrammatical = buildCacheConfigProgrammaticalForSql(cacheName, true, false);

        CommonCache cacheAdapter = new ThinToCommonCacheAdapter(thinClient.getOrCreateCache(cacheCfgForThinClient).withKeepBinary());
        PERSON_SQL.setCache(cacheAdapter);

        break;
      }
    }
  }

  private ClientCacheConfiguration buildCacheConfigForThinClient(String cacheName) {
    ClientCacheConfiguration clientCacheConfiguration = new ClientCacheConfiguration();
    clientCacheConfiguration.setName(cacheName);
    return clientCacheConfiguration;
  }

  enum IndexableTypes {
    STRING(String.class),
    INTEGER(Integer.class),
    LONG(Long.class),
    BIGDECIMAL(BigDecimal.class),
    LOCALDATE(LocalDate.class),
    LOCALDATETIME(LocalDateTime.class),
    LIST(List.class),
    ;

    @Getter
    private final Class<?> type;

    IndexableTypes(Class<?> type) {
      this.type = type;
    }

    public static boolean isIndexable(Class<?> type) {
      if (type.isPrimitive()) {
        return true;
      }

      return Arrays.stream(values()).map(IndexableTypes::getType).anyMatch(type::equals);
    }
  }

  public boolean isSerializableType(Class<?> type) {
    if (type.isPrimitive()) {
      return true;
    }

    if (type.isArray()) {
      return isSerializableType(type.getComponentType());
    }

    return Serializable.class.isAssignableFrom(type);
  }

  private ClientCacheConfiguration buildCacheConfigForThinClientForSql(String cacheName) {
    LinkedHashMap<String, String> fields = new LinkedHashMap<>();
    List<QueryIndex> indexes = new ArrayList<>();

    for (Field field : Person.class.getDeclaredFields()) {
      Class<?> type = field.getType();
      String canonicalName = type.getCanonicalName();
      if (canonicalName == null) {
        log.error("Field type is null: {}", canonicalName);
      }

      if (!isSerializableType(type)) {
        log.error("Field type is not serializable: {}", canonicalName);
        continue;
      }

      fields.put(field.getName(), canonicalName);
      if (IndexableTypes.isIndexable(type)) {
        indexes.add(new QueryIndex(field.getName()));
      }
    }

    QueryEntity queryEntity = new QueryEntity()
        .setKeyType(Integer.class.getName())
        .setValueType(Person.class.getName())
        .setTableName(Person.class.getSimpleName())
        .setFields(fields)
        // .setKeyFieldName("field1")
        .setIndexes(indexes);

    ClientCacheConfiguration clientCacheConfiguration = new ClientCacheConfiguration();
    clientCacheConfiguration.setName(cacheName);
    clientCacheConfiguration.setSqlSchema(cacheName);
    clientCacheConfiguration.setQueryEntities(queryEntity);
    return clientCacheConfiguration;
  }

  private static CacheConfiguration<Integer, Person> buildCacheConfigByAnnotationForSql(String cacheName) {
    CacheConfiguration<Integer, Person> cacheCfg = new CacheConfiguration<>(cacheName);
    cacheCfg.setStoreKeepBinary(true);
    cacheCfg.setIndexedTypes(Integer.class, Person.class);
    return cacheCfg;
  }

  private static CacheConfiguration<Integer, Person> buildCacheConfigProgrammaticalForSql(
      String cacheName,
      boolean withSecondaries,
      boolean withComposite) {

    QueryEntity entity = new QueryEntity();
    entity.setKeyType(Integer.class.getName());
    entity.setValueType(Person.class.getName());
    entity.setTableName("PERSON");
    entity.setFields(buildFields());
    entity.setIndexes(buildIndexes(withSecondaries, withComposite));

    CacheConfiguration<Integer, Person> cacheCfg = new CacheConfiguration<>(cacheName);
    cacheCfg.setStoreKeepBinary(true);
    cacheCfg.setQueryEntities(List.of(entity));
    return cacheCfg;
  }

  private static List<QueryIndex> buildIndexes(boolean withSecondaries, boolean withComposite) {
    List<QueryIndex> indexes = new ArrayList();

    if (withSecondaries) {
      indexes.addAll(List.of(
          new QueryIndex("field2"),
          new QueryIndex("field3"),
          new QueryIndex("field4"),
          new QueryIndex("field5")));
    }

    if (withComposite) {
      LinkedHashMap<String, Boolean> compositeIdxFields = new LinkedHashMap<>();
      compositeIdxFields.put("field2", true);  // ASC
      compositeIdxFields.put("field3", true);  // ASC
      compositeIdxFields.put("field4", true);  // ASC
      compositeIdxFields.put("field5", true);  // ASC
      indexes.add(new QueryIndex(compositeIdxFields, QueryIndexType.SORTED).setName("idx2345"));
    }

    return indexes;
  }

  private static LinkedHashMap<String, String> buildFields() {
    LinkedHashMap<String, String> fields = new LinkedHashMap<>();
    fields.put("field1", "java.lang.Integer");
    fields.put("field2", "java.lang.String");
    fields.put("field3", "java.lang.Long");
    fields.put("field4", "java.math.BigDecimal");
    fields.put("field5", "java.time.LocalDate");
    fields.put("field6", "com.turib.hadidilek.poc.ignite.model.PersonType");
    fields.put("field7", "com.turib.hadidilek.poc.ignite.model.PersonDetail");
    fields.put("field8", "java.util.List<com.turib.hadidilek.poc.ignite.model.PersonDetail>");
    fields.put("field9", "java.time.LocalDateTime");
    fields.put("field10", "java.lang.String");
    return fields;
  }
}

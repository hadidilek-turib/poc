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
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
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
        ClientCacheConfiguration thinCacheCfg = buildCacheConfigForThinClient(cacheName);
        CacheConfiguration thickCacheCfg = new CacheConfiguration<>(cacheName).setStoreKeepBinary(true);
        PERSON_SCAN.setCache(new ThickToCommonCacheAdapter(thickClient.getOrCreateCache(thickCacheCfg).withKeepBinary()));
        break;
      }

      case PERSON_SQL: {
        ClientCacheConfiguration thinCacheCfg = buildCacheConfigForThinClientForSql(cacheName);
        var thickCacheCfgByAnnotation = buildCacheConfigByAnnotationForSql(cacheName);
        var thickCacheCfgProgrammatical = buildCacheConfigProgrammaticalForSql(cacheName);

        CommonCache cacheAdapter = new ThickToCommonCacheAdapter(thickClient.getOrCreateCache(thickCacheCfgProgrammatical).withKeepBinary());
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

  private static CacheConfiguration<Integer, Person> buildCacheConfigByAnnotationForSql(String cacheName) {
    CacheConfiguration<Integer, Person> cacheCfg = new CacheConfiguration<>(cacheName);
    cacheCfg.setStoreKeepBinary(true);
    cacheCfg.setIndexedTypes(Integer.class, Person.class);
    return cacheCfg;
  }

  private static ClientCacheConfiguration buildCacheConfigForThinClientForSql(String cacheName) {
    ClientCacheConfiguration clientCacheConfiguration = new ClientCacheConfiguration();
    clientCacheConfiguration.setName(cacheName);
    clientCacheConfiguration.setSqlSchema(cacheName);
    clientCacheConfiguration.setQueryEntities(buildtQueryEntities(false));
    return clientCacheConfiguration;
  }

  private static CacheConfiguration<Integer, Person> buildCacheConfigProgrammaticalForSql(String cacheName) {
    CacheConfiguration<Integer, Person> cacheCfg = new CacheConfiguration<>(cacheName);
    cacheCfg.setStoreKeepBinary(true);
    cacheCfg.setQueryEntities(Arrays.asList(buildtQueryEntities(false)));
    return cacheCfg;
  }

  private static QueryEntity[] buildtQueryEntities(boolean withComposite) {
    LinkedHashMap<String, String> fields = new LinkedHashMap<>();
    List<QueryIndex> indexes = new ArrayList<>();

    for (Field field : Person.class.getDeclaredFields()) {
      Class<?> type = field.getType();
      String canonicalName = type.getCanonicalName();
      if (canonicalName == null) {
        log.error("Field type is null: {}", canonicalName);
      }

      if (!isSerializable(field)) {
        log.error("Field type is not serializable: {}", canonicalName);
        continue;
      }

      fields.put(field.getName(), canonicalName);
      if (IndexableTypes.isIndexable(type)) {
        indexes.add(new QueryIndex(field.getName()));
      }
    }

    if (withComposite) {
      LinkedHashMap<String, Boolean> compositeIdxFields = new LinkedHashMap<>();
      compositeIdxFields.put("field2", true);  // ASC
      compositeIdxFields.put("field3", true);  // ASC
      compositeIdxFields.put("field4", true);  // ASC
      compositeIdxFields.put("field5", true);  // ASC
      indexes.add(new QueryIndex(compositeIdxFields, QueryIndexType.SORTED).setName("idx2345"));
    }

    QueryEntity queryEntity = new QueryEntity()
        .setKeyType(Integer.class.getName())
        .setValueType(Person.class.getName())
        .setTableName(Person.class.getSimpleName())
        .setFields(fields)
        // .setKeyFieldName("field1")
        .setIndexes(indexes);

    return new QueryEntity[]{queryEntity};
  }

  public static boolean isSerializable(Field field) {
    Class<?> type = field.getType();
    if (Collection.class.isAssignableFrom(type)) {
      type = getCollectionGenericType(field);
    }

    return isSerializableType(type);
  }

  public static boolean isSerializableType(Class<?> type) {
    if (type.isPrimitive()) {
      return true;
    }

    if (type.isArray()) {
      return isSerializableType(type.getComponentType());
    }

    return Serializable.class.isAssignableFrom(type);
  }

  public static Class<?> getCollectionGenericType(Field field) {
    Type type = field.getGenericType();
    if (type instanceof ParameterizedType pType) {
      Type[] typeArgs = pType.getActualTypeArguments();
      if (typeArgs.length == 1) {
        Type arg = typeArgs[0];
        if (arg instanceof Class<?> cls) {
          return cls;
        } else if (arg instanceof ParameterizedType nested) {
          return (Class<?>) nested.getRawType();
        }
      }
    }
    return Object.class; // fallback
  }

  enum IndexableTypes {
    STRING(String.class),
    INTEGER(Integer.class),
    LONG(Long.class),
    BIGDECIMAL(BigDecimal.class),
    LOCALDATE(LocalDate.class),
    LOCALDATETIME(LocalDateTime.class),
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
}

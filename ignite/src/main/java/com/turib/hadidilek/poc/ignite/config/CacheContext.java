package com.turib.hadidilek.poc.ignite.config;

import com.turib.hadidilek.poc.ignite.model.Person;
import jakarta.annotation.PostConstruct;
import lombok.Getter;
import lombok.Setter;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.cache.QueryEntity;
import org.apache.ignite.cache.QueryIndex;
import org.apache.ignite.cache.QueryIndexType;
import org.apache.ignite.configuration.CacheConfiguration;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;

import static com.turib.hadidilek.poc.ignite.config.CacheContext.Cache.PERSON_SCAN;
import static com.turib.hadidilek.poc.ignite.config.CacheContext.Cache.PERSON_SQL;

@Component
public class CacheContext {

  public enum Cache {
    PERSON_SCAN(null),
    PERSON_SQL(null);

    @Getter
    @Setter
    private IgniteCache cache;

    Cache(IgniteCache cache) {
      this.cache = cache;
    }
  }

  @Getter
  private Ignite client;

  public CacheContext(Ignite client) {
    this.client = client;
  }

  @PostConstruct
  public void postConstruct() {
    resetAll();
  }

  public IgniteCache<Integer, BinaryObject> getCachePersonScan() {
    return PERSON_SCAN.getCache();
  }

  public IgniteCache<Integer, Person> getCachePersonSql() {
    return PERSON_SQL.getCache();
  }

  public void resetAll() {
    for (Cache cache : Cache.values()) {
      reset(cache);
    }
  }

  public void reset(Cache cacheWrapper) {
    String cacheName = cacheWrapper.name();
    IgniteCache cache = client.cache(cacheName);
    if (cache != null) {
      cache.destroy();
    }

    switch (cacheWrapper) {
      case PERSON_SCAN: {
        CacheConfiguration<Integer, BinaryObject> cacheCfg = new CacheConfiguration<>(cacheName);
        cacheCfg.setStoreKeepBinary(true);
        PERSON_SCAN.setCache(client.getOrCreateCache(cacheCfg));
        break;
      }

      case PERSON_SQL: {
        var cacheCfgByAnnotation = buildCacheConfigByAnnotation(cacheName);
        var cacheCfgProgrammatical = buildCacheConfigProgrammatical(cacheName, true, false);

        PERSON_SQL.setCache(client.getOrCreateCache(cacheCfgByAnnotation));
        break;
      }
    }
  }

  private static CacheConfiguration<Integer, Person> buildCacheConfigByAnnotation(String cacheName) {
    CacheConfiguration<Integer, Person> cacheCfg = new CacheConfiguration<>(cacheName);
    cacheCfg.setStoreKeepBinary(true);
    cacheCfg.setIndexedTypes(Integer.class, Person.class);
    return cacheCfg;
  }

  private static CacheConfiguration<Integer, Person> buildCacheConfigProgrammatical(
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
    fields.put("field6", "java.time.LocalDateTime");
    fields.put("field7", "java.lang.String");
    fields.put("field8", "java.lang.String");
    fields.put("field9", "java.lang.String");
    fields.put("field10", "java.lang.String");
    return fields;
  }
}

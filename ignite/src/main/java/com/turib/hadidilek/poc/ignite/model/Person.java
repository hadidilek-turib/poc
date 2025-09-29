package com.turib.hadidilek.poc.ignite.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.ignite.cache.query.annotations.QuerySqlField;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Person implements Serializable {

  @QuerySqlField
  private int field1;

  @QuerySqlField(index = true)
  private String field2;

  @QuerySqlField(index = true)
  private long field3;

  @QuerySqlField(index = true)
  private BigDecimal field4;

  @QuerySqlField(index = true)
  private LocalDate field5;

  @QuerySqlField
  private LocalDateTime field6;

  @QuerySqlField
  private String field7;

  @QuerySqlField
  private String field8;

  @QuerySqlField
  private String field9;

  @QuerySqlField
  private String field10;
}

package com.turib.hadidilek.poc.ignite.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Person implements Serializable {

  private int field1;

  private String field2;

  private long field3;

  private BigDecimal field4;

  private LocalDate field5;

  private LocalDateTime field6;

  private String field7;

  private String field8;

  private String field9;

  private String field10;
}

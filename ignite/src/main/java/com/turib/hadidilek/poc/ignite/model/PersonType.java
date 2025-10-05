package com.turib.hadidilek.poc.ignite.model;

import java.io.Serializable;

public enum PersonType implements Serializable {

  TYPE1("type1"),
  TYPE2("type2"),
  TYPE3("type3"),
  ;

  private String value;

  PersonType(final String value) {
    this.value = value;
  }
}

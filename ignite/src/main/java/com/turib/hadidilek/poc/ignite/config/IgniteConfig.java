package com.turib.hadidilek.poc.ignite.config;

import org.apache.ignite.Ignite;
import org.apache.ignite.Ignition;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.springdoc.webmvc.core.service.RequestService;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration
public class IgniteConfig {

  //  @Bean(name = "igniteServer", destroyMethod = "close")
  public Ignite igniteServer() {
    IgniteConfiguration cfg = new IgniteConfiguration();
    cfg.setIgniteInstanceName("ignite-server");
    cfg.setClientMode(false);
    cfg.setPeerClassLoadingEnabled(true);
    return Ignition.start(cfg);
  }

  @Bean(name = "igniteClient", destroyMethod = "close")
//  @DependsOn("igniteServer")
  public Ignite igniteThickClient(RequestService requestService) {
    TcpDiscoverySpi discoverySpi = new TcpDiscoverySpi();
    TcpDiscoveryVmIpFinder ipFinder = new TcpDiscoveryVmIpFinder();
    ipFinder.setAddresses(List.of("127.0.0.1:47500"));
    discoverySpi.setIpFinder(ipFinder);

    IgniteConfiguration cfg = new IgniteConfiguration();
    cfg.setIgniteInstanceName("ignite-client");
    cfg.setClientMode(true);
    cfg.setPeerClassLoadingEnabled(true);
    cfg.setDiscoverySpi(discoverySpi);

    Ignite client = Ignition.start(cfg);
    System.out.println("Thick client started: " + client.name());

    return client;
  }

  @Bean(destroyMethod = "close")
//  @DependsOn("igniteServer")
  public IgniteClient igniteThinClient() {
    ClientConfiguration clientCfg = new ClientConfiguration().setAddresses("127.0.0.1:10800");
    IgniteClient client = Ignition.startClient(clientCfg);
    System.out.println("Thın client started.");

    return client;
  }
}

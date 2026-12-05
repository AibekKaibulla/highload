package com.polls.common.db;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.datasource.LazyConnectionDataSourceProxy;

import javax.sql.DataSource;
import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableConfigurationProperties(DbRoutingProperties.class)
public class RoutingDataSourceConfig {

    @Bean
    @Primary
    @ConfigurationProperties("spring.datasource")
    public DataSourceProperties primaryDataSourceProperties() {
        return new DataSourceProperties();
    }

    @Bean
    @ConfigurationProperties("spring.datasource.hikari")
    public HikariConfig primaryHikariConfig() {
        return new HikariConfig();
    }

    @Bean
    @ConfigurationProperties("spring.datasource.replica")
    public DataSourceProperties replicaDataSourceProperties() {
        return new DataSourceProperties();
    }

    @Bean
    @ConfigurationProperties("spring.datasource.replica.hikari")
    public HikariConfig replicaHikariConfig() {
        return new HikariConfig();
    }

    @Bean(destroyMethod = "close")
    public HikariDataSource primaryDataSource(DataSourceProperties primaryProps,
                                              @Qualifier("primaryHikariConfig") HikariConfig hikari) {
        hikari.setJdbcUrl(primaryProps.determineUrl());
        hikari.setUsername(primaryProps.determineUsername());
        hikari.setPassword(primaryProps.determinePassword());
        if (hikari.getPoolName() == null) {
            hikari.setPoolName("hikari-primary");
        }
        return new HikariDataSource(hikari);
    }

    @Bean(destroyMethod = "close")
    public HikariDataSource replicaDataSource(@Qualifier("replicaDataSourceProperties") DataSourceProperties replicaProps,
                                              @Qualifier("replicaHikariConfig") HikariConfig hikari,
                                              DataSourceProperties primaryProps) {
        String url = replicaProps.getUrl();
        if (url == null || url.isBlank()) {
            return null;
        }
        hikari.setJdbcUrl(url);
        hikari.setUsername(replicaProps.getUsername() != null ? replicaProps.getUsername() : primaryProps.determineUsername());
        hikari.setPassword(replicaProps.getPassword() != null ? replicaProps.getPassword() : primaryProps.determinePassword());
        if (hikari.getPoolName() == null) {
            hikari.setPoolName("hikari-replica");
        }
        return new HikariDataSource(hikari);
    }

    @Bean(destroyMethod = "close")
    public HikariDataSource replicaProbeDataSource(DbRoutingProperties routingProps,
                                                   @Qualifier("replicaDataSourceProperties") DataSourceProperties replicaProps,
                                                   DataSourceProperties primaryProps) {
        String directUrl = routingProps.getReplicaDirectUrl();
        String url = (directUrl != null && !directUrl.isBlank()) ? directUrl : replicaProps.getUrl();
        if (url == null || url.isBlank()) {
            return null;
        }
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(url);
        cfg.setUsername(!routingProps.getReplicaUsername().isBlank()
                ? routingProps.getReplicaUsername()
                : (replicaProps.getUsername() != null ? replicaProps.getUsername() : primaryProps.determineUsername()));
        cfg.setPassword(!routingProps.getReplicaPassword().isBlank()
                ? routingProps.getReplicaPassword()
                : (replicaProps.getPassword() != null ? replicaProps.getPassword() : primaryProps.determinePassword()));
        cfg.setPoolName("hikari-replica-probe");
        cfg.setMaximumPoolSize(2);
        cfg.setMinimumIdle(1);
        cfg.setConnectionTimeout(1000);
        return new HikariDataSource(cfg);
    }

    @Bean
    public ReplicaLagMonitor replicaLagMonitor(DbRoutingProperties routingProps,
                                               @Qualifier("replicaProbeDataSource") ObjectProvider<HikariDataSource> probe,
                                               MeterRegistry metrics) {
        // A @Bean method that returns null registers a NullBean: inject it through ObjectProvider,
        // a plain parameter fails when no replica is configured (SIS4 runs without one).
        return new ReplicaLagMonitor(routingProps, probe.getIfAvailable(), metrics);
    }

    @Bean
    @Primary
    public DataSource dataSource(@Qualifier("primaryDataSource") HikariDataSource primary,
                                 @Qualifier("replicaDataSource") ObjectProvider<HikariDataSource> replicaProvider,
                                 ReplicaLagMonitor lagMonitor,
                                 MeterRegistry metrics) {
        HikariDataSource replica = replicaProvider.getIfAvailable();
        if (replica == null) {
            return primary;
        }
        DbRoutingDataSource routing = new DbRoutingDataSource(lagMonitor, metrics);
        Map<Object, Object> targets = new HashMap<>();
        targets.put(DbRoutingDataSource.PRIMARY_KEY, primary);
        targets.put(DbRoutingDataSource.REPLICA_KEY, replica);
        routing.setTargetDataSources(targets);
        routing.setDefaultTargetDataSource(primary);
        routing.afterPropertiesSet();
        // LazyConnectionDataSourceProxy defers connection acquisition until the first SQL statement,
        // so TransactionSynchronizationManager.isCurrentTransactionReadOnly() and DbRouteContext are set.
        return new LazyConnectionDataSourceProxy(routing);
    }
}

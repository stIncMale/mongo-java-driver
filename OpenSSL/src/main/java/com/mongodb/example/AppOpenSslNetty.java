/*
 * Copyright 2026-present MongoDB, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.mongodb.example;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.connection.TransportSettings;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLException;

/**
 * Uses <a href="https://openssl-library.org/">OpenSSL</a>
 * via <a href="https://netty.io/wiki/forked-tomcat-native.html">Netty Tomcat Native</a>.
 */
public final class AppOpenSslNetty {
    static final String CONNECTION_STRING = System.getenv("JAVA_6384_CONNECTION_STRING");
    static final Logger LOGGER = LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);

    private AppOpenSslNetty() {}

    public static void main(String... args) {
        LOGGER.info("\n\n=============================== Use OpenSSL via Netty ===============================\n\n");
        try (MongoClient client = MongoClients.create(MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString(CONNECTION_STRING))
                .applyToSslSettings(builder -> builder
                        .enabled(true))
                .transportSettings(TransportSettings.nettyBuilder()
                        .sslContext(createSslContext())
                        .build())
                .build())) {
            client.listDatabaseNames().first();
        }
    }

    static SslContext createSslContext() {
        try {
            return SslContextBuilder.forClient().sslProvider(SslProvider.OPENSSL).build();
        } catch (SSLException e) {
            throw new RuntimeException(e);
        }
    }
}

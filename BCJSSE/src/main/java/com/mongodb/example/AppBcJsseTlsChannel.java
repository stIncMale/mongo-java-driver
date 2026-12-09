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
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import reactor.core.publisher.Mono;

import static com.mongodb.example.AppBcJsse.CONNECTION_STRING;
import static com.mongodb.example.AppBcJsse.LOGGER;
import static com.mongodb.example.AppBcJsse.createSslContext;

/**
 * Uses
 * <a href="https://downloads.bouncycastle.org/java/docs/bctls-jdk15to18-javadoc/org/bouncycastle/jsse/provider/BouncyCastleJsseProvider.html">BCJSSE provider</a>
 * through <a href="https://github.com/marianobarrios/tls-channel">TLS Channel</a> vendored by the driver.
 */
public final class AppBcJsseTlsChannel {
    private AppBcJsseTlsChannel() {}

    public static void main(String... args) {
        LOGGER.info("\n\n=============================== Use BCJSSE through TLS Channel ===============================\n\n");
        try (MongoClient client = MongoClients.create(MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString(CONNECTION_STRING))
                .applyToSslSettings(builder -> builder
                        .enabled(true)
                        .context(createSslContext()))
                .build())) {
            Mono.from(client.listDatabaseNames()).block();
        }
    }
}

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
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.jsse.provider.BouncyCastleJsseProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.bridge.SLF4JBridgeHandler;

import javax.net.ssl.SSLContext;
import java.security.KeyManagementException;
import java.security.NoSuchAlgorithmException;

/**
 * Uses
 * <a href="https://docs.oracle.com/en/java/javase/27/security/java-secure-socket-extension-jsse-reference-guide.html#GUID-59EC25A8-4CE4-4D94-896B-8E6FB23C2838">SunJSSE provider</a>.
 */
public final class AppBcJsse {
    static final String CONNECTION_STRING = System.getenv("JAVA_6384_CONNECTION_STRING");
    static final Logger LOGGER = LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);

    static {
        SLF4JBridgeHandler.removeHandlersForRootLogger();
        SLF4JBridgeHandler.install();
    }

    private AppBcJsse() {}

    public static void main(String... args) {
        LOGGER.info("\n\n=============================== Use BCJSSE ===============================\n\n");
        try (MongoClient client = MongoClients.create(MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString(CONNECTION_STRING))
                .applyToSslSettings(builder -> builder
                        .enabled(true)
                        .context(createSslContext()))
                .build())) {
            client.listDatabaseNames().first();
        }
    }

    static SSLContext createSslContext() {
        SSLContext sslContext;
        try {
            sslContext = SSLContext.getInstance("TLS", new BouncyCastleJsseProvider(new BouncyCastleProvider()));
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
        try {
            sslContext.init(null, null, null);
        } catch (KeyManagementException e) {
            throw new RuntimeException(e);
        }
        return sslContext;
    }
}

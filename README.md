# MongoDB JVM drivers

This is a report of the results of experiment checking how to enable the TLS 1.3
with the [X25519MLKEM768](https://www.rfc-editor.org/info/rfc10024/#section-7.1) hybrid key agreement mechanism:

- [RFC 10024: Post-Quantum Traditional (PQ/T) Hybrid Key Agreement Mechanisms for TLS 1.3](https://www.rfc-editor.org/info/rfc10024/)
- [Java Security Standard Algorithm Names. Named Groups](https://docs.oracle.com/en/java/javase/27/docs/specs/security/standard-names.html#named-groups)

The experiments have been conducted with the drivers 5.17.0, but all the configuration API needed is available starting at 4.4.0.

**Important**: communications with a KMS provider were not explicitly testes,
but since they use either the Java SE in synchronous drivers,
or the [TLS Channel](https://github.com/marianobarrios/tls-channel) vendored by the asynchronous drivers,
the results of the experiments must be the same.

The following TLS implementations were tested:

- [SunJSSE provider](https://docs.oracle.com/en/java/javase/27/security/java-secure-socket-extension-jsse-reference-guide.html#GUID-59EC25A8-4CE4-4D94-896B-8E6FB23C2838) having [JEP 527](https://openjdk.org/jeps/527)
  - directly via the [Java SE API](https://docs.oracle.com/en/java/javase/27/docs/api/index.html)
  - indirectly via the [Java SE API](https://docs.oracle.com/en/java/javase/27/docs/api/index.html) through the vendored [TLS Channel](https://github.com/marianobarrios/tls-channel)
  - indirectly via the [Java SE API](https://docs.oracle.com/en/java/javase/27/docs/api/index.html) through [Netty](https://netty.io/)
- [Bouncy Castle Java](https://www.bouncycastle.org/documentation/documentation-java/) and [BCJSSE provider](https://downloads.bouncycastle.org/java/docs/bctls-jdk18on-javadoc/org/bouncycastle/jsse/provider/BouncyCastleJsseProvider.html)
  - directly via the [Java SE API](https://docs.oracle.com/en/java/javase/27/docs/api/index.html)
  - indirectly via the [Java SE API](https://docs.oracle.com/en/java/javase/27/docs/api/index.html) through the vendored [TLS Channel](https://github.com/marianobarrios/tls-channel)
  - indirectly via the [Java SE API](https://docs.oracle.com/en/java/javase/27/docs/api/index.html) through [Netty](https://netty.io/)
- [OpenSSL](https://openssl-library.org/)
  - indirectly via [Netty Tomcat Native](https://netty.io/wiki/forked-tomcat-native.html) through [Netty](https://netty.io/)

## [SunJSSE provider](https://docs.oracle.com/en/java/javase/27/security/java-secure-socket-extension-jsse-reference-guide.html#GUID-59EC25A8-4CE4-4D94-896B-8E6FB23C2838) having [JEP 527](https://openjdk.org/jeps/527)

See https://bugs.openjdk.org/browse/JDK-8314323 for the list of JDKs that definitely have the JEP
(a vendor other than Oracle may have the JEP backported to more versions):

- [OpenJDK JDK](https://openjdk.org/projects/jdk/), [Oracle JDK](https://www.oracle.com/java/technologies/downloads/) 27
- [OpenJDK JDK](https://openjdk.org/projects/jdk/), [Oracle JDK](https://www.oracle.com/java/technologies/downloads/) 25.0.5
- [OpenJDK JDK](https://openjdk.org/projects/jdk/), [Oracle JDK](https://www.oracle.com/java/technologies/downloads/) 21.0.14
- [OpenJDK JDK](https://openjdk.org/projects/jdk/), [Oracle JDK](https://www.oracle.com/java/technologies/downloads/) 17.0.22

Tested on:

- [Liberica JDK 27.0.1.1](https://bell-sw.com/pages/downloads/?version=java-27&vtabs=true)
- [Liberica JDK 25.0.5.1](https://bell-sw.com/pages/downloads/?version=java-25&vtabs=true)
- **did not test** [OpenJDK JDK](https://openjdk.org/projects/jdk/) 21.0.14, 17.0.22, as there are no readily available distributions

### Applicability and configuration

May be used to communicate with a [MongoDB cluster](https://www.mongodb.com/docs/manual/reference/glossary/#std-term-cluster)
and with a [KMS provider](https://www.mongodb.com/docs/manual/core/queryable-encryption/fundamentals/kms-providers/).

No additional configuration is needed, provided that you have TLS enabled in the driver.

### Run

Expose the MongoDB connection string to the test applications: 

```console
export JAVA_6384_CONNECTION_STRING=...
```

Run the test applications:

```console
./JEP527/mvnw clean verify --file ./JEP527/pom.xml -Djavax.net.debug=ssl:handshake -DjavaVersion="$(java -XshowSettings:properties -version 2>&1 | awk '/java.specification.version/ {print $3}')" 2>&1 | awk '
    /======/                                                                { print "\n\n" $0 "\n\n"; next }
    /org\.mongodb\.driver\.client - MongoClient with metadata/              { print; next }
    /^"ClientHello": \{/                                                    { print; inClientHello=1; inExtensions=inBlock=0; next }
    inClientHello && /^[ \t]*"extensions"/                                  { print; inExtensions=1; next }
    inExtensions && /"supported_groups \(10\)"|"supported_versions \(43\)"/ { print; inBlock=1; next }
    inBlock && /^    \}/                                                    { inBlock=0; next }
    inBlock                                                                 { print; next }
    inExtensions && /^  \]/                                                 { inExtensions=0; next }
    inClientHello && /^\}/                                                  { inClientHello=0 }'
```

## [Bouncy Castle Java](https://www.bouncycastle.org/documentation/documentation-java/) and [BCJSSE provider](https://downloads.bouncycastle.org/java/docs/bctls-jdk18on-javadoc/org/bouncycastle/jsse/provider/BouncyCastleJsseProvider.html)

Support for X25519MLKEM768 was added in Bouncy Castle Java 1.87:

- https://www.bouncycastle.org/resources/new-release-bouncy-castle-java-1-87

Tested on:

- [Liberica JDK 27.0.1.1](https://bell-sw.com/pages/downloads/?version=java-27&vtabs=true)
- [Liberica JDK 8u514](https://bell-sw.com/pages/downloads/?version=java-8&vtabs=true)

### Applicability and configuration

May be used to communicate with a [MongoDB cluster](https://www.mongodb.com/docs/manual/reference/glossary/#std-term-cluster)
and with a [KMS provider](https://www.mongodb.com/docs/manual/core/queryable-encryption/fundamentals/kms-providers/).

The driver must be instructed to use the BCJSSE provider:

```java
import java.util.HashMap;
import javax.net.ssl.SSLContext;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.jsse.provider.BouncyCastleJsseProvider;
import com.mongodb.MongoClientSettings;
...
SSLContext sslContext = SSLContext.getInstance(
        "TLS",
        new BouncyCastleJsseProvider(new BouncyCastleProvider()));
sslContext.init(null, null, null);
HashMap<String, SSLContext> kmsProviderSslContextMap = new HashMap<>();
kmsProviderSslContextMap.put("<your KMS provider key>", sslContext);
MongoClientSettings mongoClientSettings = MongoClientSettings.builder()
        .applyToSslSettings(builder -> builder
                .enabled(true)
                .context(sslContext))
        .autoEncryptionSettings(AutoEncryptionSettings.builder()
                .kmsProviderSslContextMap(kmsProviderSslContextMap)
                .build())
        .build();
```

### Run

Expose the MongoDB connection string to the test applications:

```console
export JAVA_6384_CONNECTION_STRING=...
```

Install [`tshark`](https://www.wireshark.org/docs/man-pages/tshark.html), for example:

```console
brew install wireshark
```

Start capturing and printing the supported group names advertised by the client. Notes:

- the network interface on your computer may not be `utun0`.
- 27017 is the TCP port on the server.

```console
sudo tshark -i utun0 -f "tcp port 27017" -Y "tls.handshake.type == 1" -O tls | grep -A5 "Extension: supported_groups"
```

Run the test applications:

```console
./BCJSSE/mvnw clean verify --file ./BCJSSE/pom.xml -DjavaVersion="$(java -XshowSettings:properties -version 2>&1 | awk '/java.specification.version/ {print $3}')" | awk '
    /======/                                                   { print "\n\n" $0 "\n\n"; next }
    /org\.mongodb\.driver\.client - MongoClient with metadata/ { print; next }
    /selected protocol version/                                { print; next }'
```

## [OpenSSL](https://openssl-library.org/)

Support for X25519MLKEM768 was added in OpenSSL 3.5:

- https://openssl-library.org/news/openssl-3.5-notes/#major-changes-between-openssl-34-and-openssl-350-8-apr-2025
- https://openssl-corporation.org/post-quantum.html

Tested using [`io.netty:netty-tcnative-boringssl-static:2.0.65.Final`](https://central.sonatype.com/artifact/io.netty/netty-tcnative-boringssl-static/2.0.65.Final) on:

- [Liberica JDK 27.0.1.1](https://bell-sw.com/pages/downloads/?version=java-27&vtabs=true)
- [Liberica JDK 8u514](https://bell-sw.com/pages/downloads/?version=java-8&vtabs=true)

Note that [BoringSSL](https://boringssl.googlesource.com/boringssl) release cadence is unrelated to the OpenSSL release cadence,
which means a BoringSSL release does not have to correspond to an OpenSSL release.
On top of that, [Netty Tomcat Native](https://netty.io/wiki/forked-tomcat-native.html) does not document which version of BoringSSL it includes.

### Applicability and configuration

May be used to communicate with a [MongoDB cluster](https://www.mongodb.com/docs/manual/reference/glossary/#std-term-cluster),
but **not** with a [KMS provider](https://www.mongodb.com/docs/manual/core/queryable-encryption/fundamentals/kms-providers/).
The other TLS implementations described above can be used to communicate with a KMS provider
while using OpenSSL to communicate with a MongoDB cluster.

The driver must be instructed to use OpenSSL:

```java
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import com.mongodb.connection.TransportSettings;
import com.mongodb.MongoClientSettings;
...
SslContext sslContext = SslContextBuilder
        .forClient()
        .sslProvider(SslProvider.OPENSSL)
        .build();
MongoClientSettings mongoClientSettings = MongoClientSettings.builder()
        .applyToSslSettings(builder -> builder
                .enabled(true))
        .transportSettings(TransportSettings.nettyBuilder()
                .sslContext(sslContext)
                .build())
        .build();
```

### Run

Expose the MongoDB connection string to the test applications:

```console
export JAVA_6384_CONNECTION_STRING=...
```

Install [`tshark`](https://www.wireshark.org/docs/man-pages/tshark.html), for example:

```console
brew install wireshark
```

Start capturing and printing the supported group names advertised by the client.
Notes:
- the network interface on your computer may not be `utun0`.
- 27017 is the TCP port on the server.

```console
sudo tshark -i utun0 -f "tcp port 27017" -Y "tls.handshake.type == 1" -O tls | grep -A5 -e "Extension: supported_versions" -e "Extension: supported_groups"
```

Run the test applications:

```console
./OpenSSL/mvnw clean verify --file ./OpenSSL/pom.xml -DjavaVersion="$(java -XshowSettings:properties -version 2>&1 | awk '/java.specification.version/ {print $3}')" | awk '
    /======/                                                   { print "\n\n" $0 "\n\n"; next }
    /tcnative/                                                 { print; next }
    /Supported protocols/                                      { print; next }
    /org\.mongodb\.driver\.client - MongoClient with metadata/ { print; next }'
```

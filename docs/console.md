# Eventify Console

Eventify Console is an ops UI for inspecting aggregates, events and command outcomes.

## Run it

```bash
docker run -p 8080:8080 ghcr.io/alikelleci/eventify-console:latest
```

Open `http://localhost:8080`.

## Connect an application

Add the client dependency and register the plugin.

```xml
<dependency>
    <groupId>io.github.alikelleci</groupId>
    <artifactId>eventify-console-client</artifactId>
    <version>x.y.z</version>
</dependency>
```

```java
Eventify eventify = Eventify.builder()
    .streamsConfig(config)
    .registerPlugin(EventifyConsoleClient.builder()
        .url("http://localhost:8080")
        .build())
    .build();
```

Connected applications appear automatically. The console can show stored events, aggregate state and recent command outcomes.

## Secure it

For production, protect both the UI and application connection:

- Set `EVENTIFY_CONSOLE_APPTOKEN` on the console and pass the same value with `.token(...)` in each client.
- Configure OpenID Connect with `EVENTIFY_CONSOLE_OIDC_ISSUERURI`, `EVENTIFY_CONSOLE_OIDC_CLIENTID` and `EVENTIFY_CONSOLE_OIDC_CLIENTSECRET`.

Any OpenID Connect provider that signs its ID tokens with RS256, the default, works. Register two addresses with it, with HTTPS in production:

- Redirect URI: `<scheme>://<console-address>/login/oauth2/code/sso`
- Redirect URI after logout: `<scheme>://<console-address>/console/`

Everyone who can log in can use the whole console, including Retry.

Each time an access token runs out, the console checks with the identity provider that the login is still allowed, so a person who is blocked there loses access. This needs a refresh token; some providers only give one with an extra scope: `EVENTIFY_CONSOLE_OIDC_SCOPES=openid,profile,email,offline_access`. In any case a login ends after 12 hours; change this with `EVENTIFY_CONSOLE_OIDC_MAXSESSIONAGE`.

You can also leave the login to a firewall or proxy, such as CloudFront, and configure no OpenID Connect. Make sure the console can only be reached through it: without a login, everyone who can reach the console can use all of it.

Behind a proxy:

- Let WebSocket connections to `/rsocket` through, without a login page: the applications connect there.
- With OpenID Connect, pass on the original `Host` and set `X-Forwarded-Proto: https`. Otherwise the redirect URI is wrong and logging in fails.

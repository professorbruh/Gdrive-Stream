package com.drivestream.storage;

import com.google.api.client.auth.oauth2.Credential;
import com.google.api.client.extensions.java6.auth.oauth2.AuthorizationCodeInstalledApp;
import com.google.api.client.extensions.jetty.auth.oauth2.LocalServerReceiver;
import com.google.api.client.googleapis.auth.oauth2.GoogleAuthorizationCodeFlow;
import com.google.api.client.googleapis.auth.oauth2.GoogleClientSecrets;
import com.google.api.client.googleapis.javanet.GoogleNetHttpTransport;
import com.google.api.client.http.HttpRequestInitializer;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.api.client.json.JsonFactory;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.client.util.store.FileDataStoreFactory;
import com.google.api.services.drive.Drive;
import com.google.api.services.drive.DriveScopes;
import com.google.auth.http.HttpCredentialsAdapter;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.GeneralSecurityException;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

/**
 * Loads configuration and builds the authenticated Google Drive service.
 *
 * Supports two authentication modes (auto-detected from the JSON file):
 *
 * <ul>
 *   <li><b>Service Account</b> — JSON contains {@code "type": "service_account"}.
 *       Files are created in a shared folder (the folder must be shared with
 *       the service account email as Editor).</li>
 *   <li><b>OAuth 2.0 User Consent</b> — JSON contains {@code "installed"} or
 *       {@code "web"} key (OAuth client credentials). Opens a browser on first
 *       run; refresh tokens are cached in the {@code tokens/} directory.</li>
 * </ul>
 *
 * Configuration is read from (in priority order):
 *   1. Environment variables (DRIVESTREAM_CREDENTIALS_PATH, DRIVESTREAM_ROOT_FOLDER_ID)
 *   2. application.properties on the classpath
 */
public class GoogleDriveConfig {

    private static final Logger log = LoggerFactory.getLogger(GoogleDriveConfig.class);
    private static final String PROPS_FILE = "application.properties";
    private static final JsonFactory JSON_FACTORY = GsonFactory.getDefaultInstance();
    private static final List<String> SCOPES = Collections.singletonList(DriveScopes.DRIVE);
    private static final String TOKENS_DIR = "tokens";

    private final String credentialsPath;
    private final String rootFolderId;
    private final String applicationName;
    private final int defaultPartitions;

    private Drive driveService;

    // ── Construction ─────────────────────────────────────────────

    public GoogleDriveConfig() {
        Properties props = loadProperties();

        this.credentialsPath = resolveProperty(props,
                "DRIVESTREAM_CREDENTIALS_PATH", "drivestream.credentials-path", "credentials.json");
        this.rootFolderId = resolveProperty(props,
                "DRIVESTREAM_ROOT_FOLDER_ID", "drivestream.root-folder-id", null);
        this.applicationName = resolveProperty(props,
                "DRIVESTREAM_APPLICATION_NAME", "drivestream.application-name", "DriveStream Platform");
        this.defaultPartitions = Integer.parseInt(resolveProperty(props,
                "DRIVESTREAM_DEFAULT_PARTITIONS", "drivestream.default-partitions", "2"));

        if (rootFolderId == null || rootFolderId.isBlank() || "YOUR_FOLDER_ID_HERE".equals(rootFolderId)) {
            throw new IllegalStateException(
                    "Google Drive root folder ID is not configured. " +
                    "Set 'drivestream.root-folder-id' in application.properties or " +
                    "the DRIVESTREAM_ROOT_FOLDER_ID environment variable. " +
                    "See SETUP_GUIDE.md for instructions.");
        }

        log.info("DriveStream config loaded — credentials: {}, rootFolder: {}, partitions: {}",
                credentialsPath, rootFolderId, defaultPartitions);
    }

    /**
     * Creates a config with explicit values (useful for testing or programmatic setup).
     */
    public GoogleDriveConfig(String credentialsPath, String rootFolderId) {
        this.credentialsPath = credentialsPath;
        this.rootFolderId = rootFolderId;
        this.applicationName = "DriveStream Platform";
        this.defaultPartitions = 2;
    }

    // ── Public API ───────────────────────────────────────────────

    /**
     * Returns a lazily-initialized, authenticated Google Drive service.
     * Auto-detects auth mode from the credentials JSON file.
     */
    public synchronized Drive getDriveService() {
        if (driveService == null) {
            try {
                NetHttpTransport httpTransport = GoogleNetHttpTransport.newTrustedTransport();
                HttpRequestInitializer requestInitializer = buildAuthInitializer(httpTransport);

                driveService = new Drive.Builder(httpTransport, JSON_FACTORY, requestInitializer)
                        .setApplicationName(applicationName)
                        .build();

                log.info("Google Drive service initialized successfully");
            } catch (IOException | GeneralSecurityException e) {
                throw new RuntimeException("Failed to initialize Google Drive service. " +
                        "Check your credentials file: " + credentialsPath, e);
            }
        }
        return driveService;
    }

    public String getRootFolderId() {
        return rootFolderId;
    }

    public String getApplicationName() {
        return applicationName;
    }

    public int getDefaultPartitions() {
        return defaultPartitions;
    }

    // ── Auth Detection & Initialization ──────────────────────────

    /**
     * Auto-detects the credentials type and returns the appropriate
     * HttpRequestInitializer (service account or OAuth 2.0).
     */
    private HttpRequestInitializer buildAuthInitializer(NetHttpTransport httpTransport)
            throws IOException {

        File credFile = new File(credentialsPath);
        if (!credFile.exists()) {
            throw new FileNotFoundException(
                    "Credentials file not found: " + credFile.getAbsolutePath() + "\n" +
                    "See SETUP_GUIDE.md for how to obtain credentials.");
        }

        // Read the JSON to detect auth type
        String jsonContent = Files.readString(credFile.toPath(), StandardCharsets.UTF_8);
        JsonObject jsonObj = JsonParser.parseString(jsonContent).getAsJsonObject();

        JsonElement typeElement = jsonObj.get("type");
        if (typeElement != null && "service_account".equals(typeElement.getAsString())) {
            log.info("Detected SERVICE ACCOUNT credentials — using service account auth");
            return buildServiceAccountAuth();
        } else if (jsonObj.has("installed") || jsonObj.has("web")) {
            log.info("Detected OAUTH CLIENT credentials — using OAuth 2.0 user consent flow");
            return buildOAuthAuth(httpTransport);
        } else {
            throw new IllegalStateException(
                    "Unrecognized credentials file format. Expected a service account JSON " +
                    "(with \"type\": \"service_account\") or an OAuth client JSON " +
                    "(with \"installed\" or \"web\" key). File: " + credentialsPath);
        }
    }

    /**
     * Builds auth using a Google service account JSON key.
     * The service account must have Editor access to the target Drive folder.
     */
    private HttpRequestInitializer buildServiceAccountAuth() throws IOException {
        GoogleCredentials credentials = GoogleCredentials
                .fromStream(new FileInputStream(credentialsPath))
                .createScoped(SCOPES);

        log.info("Service account authenticated successfully");
        return new HttpCredentialsAdapter(credentials);
    }

    /**
     * Builds auth using OAuth 2.0 user consent (desktop app flow).
     * Opens a browser on first run; subsequent runs use cached tokens.
     */
    private HttpRequestInitializer buildOAuthAuth(NetHttpTransport httpTransport)
            throws IOException {

        GoogleClientSecrets clientSecrets;
        try (InputStream in = new FileInputStream(credentialsPath)) {
            clientSecrets = GoogleClientSecrets.load(JSON_FACTORY, new InputStreamReader(in));
        }

        GoogleAuthorizationCodeFlow flow = new GoogleAuthorizationCodeFlow.Builder(
                httpTransport, JSON_FACTORY, clientSecrets, SCOPES)
                .setDataStoreFactory(new FileDataStoreFactory(new java.io.File(TOKENS_DIR)))
                .setAccessType("offline")
                .build();

        LocalServerReceiver receiver = new LocalServerReceiver.Builder()
                .setPort(8888)
                .build();

        log.info("Starting OAuth 2.0 authorization flow...");
        log.info("If a browser doesn't open automatically, visit the URL printed below.");

        Credential credential = new AuthorizationCodeInstalledApp(flow, receiver).authorize("user");
        log.info("OAuth 2.0 authorization successful — tokens saved to {}/", TOKENS_DIR);

        return credential;
    }

    // ── Internal ─────────────────────────────────────────────────

    private Properties loadProperties() {
        Properties props = new Properties();
        try (InputStream is = getClass().getClassLoader().getResourceAsStream(PROPS_FILE)) {
            if (is != null) {
                props.load(is);
                log.debug("Loaded {} properties from {}", props.size(), PROPS_FILE);
            } else {
                log.debug("{} not found on classpath, using env vars / defaults", PROPS_FILE);
            }
        } catch (IOException e) {
            log.warn("Failed to load {}: {}", PROPS_FILE, e.getMessage());
        }
        return props;
    }

    /**
     * Resolves a config value: env var takes priority, then properties file, then default.
     */
    private String resolveProperty(Properties props, String envKey, String propKey, String defaultValue) {
        String envVal = System.getenv(envKey);
        if (envVal != null && !envVal.isBlank()) {
            return envVal;
        }
        return props.getProperty(propKey, defaultValue);
    }
}

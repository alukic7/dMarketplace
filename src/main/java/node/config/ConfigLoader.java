package node.config;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

public class ConfigLoader {
    public static class Config {
        public String ip = "127.0.0.1";
        public int port = 5001;
        public String bootstrapIp = "127.0.0.1";
        public int bootstrapPort = 4000;
        public int weakFailureMs = 4000;
        public int strongFailureMs = 10000;
        public int artificialDelayMs = 180;
    }

    public static Config load(String path, String[] overrides) {
        Config config = new Config();
        Properties properties = new Properties();

        try (InputStream in = open(path)) {
            if (in != null) {
                properties.load(in);
            }
        } catch (IOException e) {
            throw new IllegalArgumentException("Cannot read config: " + path, e);
        }

        for (String override : overrides) {
            int idx = override.indexOf('=');
            if (idx > 0) {
                properties.setProperty(override.substring(0, idx), override.substring(idx + 1));
            }
        }

        config.ip = properties.getProperty("ip", config.ip);
        config.port = intValue(properties, "port", config.port);
        config.bootstrapIp = properties.getProperty("bootstrapIp", config.bootstrapIp);
        config.bootstrapPort = intValue(properties, "bootstrapPort", config.bootstrapPort);
        config.weakFailureMs = intValue(properties, "weakFailureMs", config.weakFailureMs);
        config.strongFailureMs = intValue(properties, "strongFailureMs", config.strongFailureMs);
        config.artificialDelayMs = intValue(properties, "artificialDelayMs", config.artificialDelayMs);
        return config;
    }

    private static InputStream open(String path) throws IOException {
        if (path != null && !path.isBlank()) {
            return new FileInputStream(path);
        }
        InputStream resource = ConfigLoader.class.getClassLoader().getResourceAsStream("node.properties");
        if (resource != null) {
            return resource;
        }
        return null;
    }

    private static int intValue(Properties properties, String key, int defaultValue) {
        String raw = properties.getProperty(key);
        if (raw == null || raw.isBlank()) {
            return defaultValue;
        }
        return Integer.parseInt(raw.trim());
    }
}

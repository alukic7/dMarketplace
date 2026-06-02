import node.Node;
import node.config.ConfigLoader;

import java.util.Arrays;

public class Main {
    public static void main(String[] args) {
        if (args.length > 0 && "bootstrap".equalsIgnoreCase(args[0])) {
            int port = args.length > 1 ? Integer.parseInt(args[1]) : 4000;
            Bootstrapper.bootstrap(port);
            return;
        }

        String configPath = null;
        int overrideStart = 0;
        if (args.length > 0 && "node".equalsIgnoreCase(args[0])) {
            overrideStart = 1;
        }
        if (args.length > overrideStart && !args[overrideStart].contains("=")) {
            configPath = args[overrideStart];
            overrideStart++;
        }

        String[] overrides = Arrays.copyOfRange(args, overrideStart, args.length);
        ConfigLoader.Config config = ConfigLoader.load(configPath, overrides);
        Node node = new Node(config);
        node.start();
        node.runConsole();
    }
}

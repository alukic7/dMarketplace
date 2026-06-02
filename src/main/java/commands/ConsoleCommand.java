package commands;

import node.Node;

import java.util.ArrayList;
import java.util.List;

public interface ConsoleCommand {
    void execute();

    default void log() {
    }

    static ConsoleCommand parse(Node node, String line) {
        List<String> tokens = tokenize(line);
        if (tokens.isEmpty()) {
            return () -> {
            };
        }
        String command = tokens.get(0);
        return switch (command) {
            case "list_item" -> {
                require(tokens.size() >= 4, "usage: list_item item_id name qty");
                String itemId = tokens.get(1);
                int qty = Integer.parseInt(tokens.get(tokens.size() - 1));
                String name = String.join(" ", tokens.subList(2, tokens.size() - 1));
                yield new ListCommand(node.market(), itemId, name, qty);
            }
            case "search" -> {
                require(tokens.size() >= 2, "usage: search name");
                yield new SearchCommand(node.search(), String.join(" ", tokens.subList(1, tokens.size())));
            }
            case "subscribe" -> {
                require(tokens.size() == 2, "usage: subscribe ip:port");
                yield new SubCommand(node.subscriptions(), tokens.get(1));
            }
            case "buy" -> {
                require(tokens.size() == 3, "usage: buy item_id qty");
                yield new BuyCommand(node.market(), tokens.get(1), Integer.parseInt(tokens.get(2)));
            }
            case "stop" -> new StopCommand(node);
            default -> () -> System.out.println("[ERR] unknown command");
        };
    }

    private static List<String> tokenize(String line) {
        List<String> tokens = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean quoted = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (c == '"') {
                quoted = !quoted;
                continue;
            }
            if (Character.isWhitespace(c) && !quoted) {
                if (!current.isEmpty()) {
                    tokens.add(current.toString());
                    current.setLength(0);
                }
                continue;
            }
            current.append(c);
        }
        if (!current.isEmpty()) {
            tokens.add(current.toString());
        }
        return tokens;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }
}

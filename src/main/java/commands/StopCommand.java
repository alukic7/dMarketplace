package commands;

import node.Node;

public class StopCommand implements ConsoleCommand {
    private final Node node;

    public StopCommand(Node node) {
        this.node = node;
    }

    @Override
    public void execute() {
        node.stop();
    }
}

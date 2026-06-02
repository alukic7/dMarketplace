package commands;

import market.SubService;

public class SubCommand implements ConsoleCommand {
    private final SubService subscriptions;
    private final String address;

    public SubCommand(SubService subscriptions, String address) {
        this.subscriptions = subscriptions;
        this.address = address;
    }

    @Override
    public void execute() {
        subscriptions.subscribe(address);
    }
}

package commands;

import market.MarketService;

public class ListCommand implements ConsoleCommand {
    private final MarketService market;
    private final String itemId;
    private final String name;
    private final int quantity;

    public ListCommand(MarketService market, String itemId, String name, int quantity) {
        this.market = market;
        this.itemId = itemId;
        this.name = name;
        this.quantity = quantity;
    }

    @Override
    public void execute() {
        market.listItem(itemId, name, quantity);
    }
}

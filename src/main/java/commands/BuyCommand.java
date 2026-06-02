package commands;

import market.MarketService;

public class BuyCommand implements ConsoleCommand {
    private final MarketService market;
    private final String itemId;
    private final int quantity;

    public BuyCommand(MarketService market, String itemId, int quantity) {
        this.market = market;
        this.itemId = itemId;
        this.quantity = quantity;
    }

    @Override
    public void execute() {
        market.buy(itemId, quantity);
    }
}

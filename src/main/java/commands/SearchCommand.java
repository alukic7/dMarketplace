package commands;

import market.SearchService;

public class SearchCommand implements ConsoleCommand {
    private final SearchService search;
    private final String query;

    public SearchCommand(SearchService search, String query) {
        this.search = search;
        this.query = query;
    }

    @Override
    public void execute() {
        search.search(query);
    }
}

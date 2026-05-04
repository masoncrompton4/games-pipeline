"""
tests/test_extractor.py

Unit tests for the RAWG extractor.

Demonstrates testing best practices:
- Mock external API calls (don't hit the real API in tests)
- Test the logic, not the network
- Run with: pytest tests/
"""

import json
from unittest.mock import MagicMock, patch

import pytest

from extract.rawg_extractor import extract_all_games, fetch_games_page


# ── Fixtures ───────────────────────────────────────────────────────────────────

def make_api_response(page: int, has_next: bool = True) -> dict:
    """Helper to build a fake RAWG API response."""
    return {
        "count": 100,
        "next": f"https://api.rawg.io/api/games?page={page+1}" if has_next else None,
        "results": [
            {
                "id": (page * 40) + i,
                "name": f"Test Game {(page * 40) + i}",
                "rating": 4.2,
                "metacritic": 85,
                "released": "2023-01-15",
                "genres": [{"id": 4, "name": "Action"}],
                "platforms": [{"platform": {"id": 1, "name": "PC"}}],
                "esrb_rating": {"id": 1, "name": "Everyone"},
            }
            for i in range(40)
        ],
    }


# ── Tests ──────────────────────────────────────────────────────────────────────

class TestFetchGamesPage:

    @patch("extract.rawg_extractor.requests.get")
    def test_returns_json_on_success(self, mock_get):
        """fetch_games_page should return the parsed JSON response."""
        mock_response = MagicMock()
        mock_response.json.return_value = make_api_response(1)
        mock_response.raise_for_status.return_value = None
        mock_get.return_value = mock_response

        result = fetch_games_page(1)

        assert "results" in result
        assert len(result["results"]) == 40

    @patch("extract.rawg_extractor.requests.get")
    def test_raises_on_http_error(self, mock_get):
        """fetch_games_page should propagate HTTP errors."""
        import requests
        mock_response = MagicMock()
        mock_response.raise_for_status.side_effect = requests.HTTPError("404 Not Found")
        mock_get.return_value = mock_response

        with pytest.raises(requests.HTTPError):
            fetch_games_page(1)


class TestExtractAllGames:

    @patch("extract.rawg_extractor.fetch_games_page")
    def test_paginates_correctly(self, mock_fetch):
        """extract_all_games should accumulate results across pages."""
        # Page 1 has results and a next URL; page 2 has results but no next
        mock_fetch.side_effect = [
            make_api_response(1, has_next=True),
            make_api_response(2, has_next=False),
        ]

        # Temporarily override MAX_PAGES to avoid running 25 pages in tests
        import extract.rawg_extractor as extractor
        original_max = extractor.MAX_PAGES
        extractor.MAX_PAGES = 2

        try:
            games = extract_all_games()
        finally:
            extractor.MAX_PAGES = original_max

        assert len(games) == 80    # 2 pages × 40 games
        assert mock_fetch.call_count == 2

    @patch("extract.rawg_extractor.fetch_games_page")
    def test_stops_when_no_next(self, mock_fetch):
        """extract_all_games should stop early when the API returns no 'next' URL."""
        mock_fetch.return_value = make_api_response(1, has_next=False)

        import extract.rawg_extractor as extractor
        original_max = extractor.MAX_PAGES
        extractor.MAX_PAGES = 10   # Would run 10 pages, but should stop at 1

        try:
            games = extract_all_games()
        finally:
            extractor.MAX_PAGES = original_max

        assert mock_fetch.call_count == 1    # Stopped after first page
        assert len(games) == 40

    @patch("extract.rawg_extractor.fetch_games_page")
    def test_returns_empty_list_if_no_results(self, mock_fetch):
        """extract_all_games should handle an empty results list gracefully."""
        mock_fetch.return_value = {"count": 0, "next": None, "results": []}

        import extract.rawg_extractor as extractor
        original_max = extractor.MAX_PAGES
        extractor.MAX_PAGES = 5

        try:
            games = extract_all_games()
        finally:
            extractor.MAX_PAGES = original_max

        assert games == []

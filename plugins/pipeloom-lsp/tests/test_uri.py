from pipeloom_lsp.uri import path_from_uri, uri_from_path


def test_drive_letter_uris() -> None:
    assert (
        path_from_uri("file:///c%3A/Users/me/shop/pipeloom.yml") == "c:/Users/me/shop/pipeloom.yml"
    )
    assert path_from_uri("file:///C:/a%20b/x.py") == "C:/a b/x.py"
    assert path_from_uri("file:///home/me/x.py") == "/home/me/x.py"
    assert path_from_uri("file://server/share/x.py") == "//server/share/x.py"


def test_uri_from_path_matches_vscode() -> None:
    assert uri_from_path("C:\\Users\\me\\a b.py") == "file:///c%3A/Users/me/a%20b.py"
    assert uri_from_path("/home/me/x.py") == "file:///home/me/x.py"
    assert uri_from_path("//server/share/x.py") == "file://server/share/x.py"


def test_round_trip() -> None:
    uri = "file:///c%3A/p/x.py"
    assert uri_from_path(path_from_uri(uri)) == uri

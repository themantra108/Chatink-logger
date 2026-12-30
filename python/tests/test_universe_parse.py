from nse_tracker.universe import parse_nse_csv


def test_parse_nse_csv():
    text = "Company Name,Industry,Symbol,Series,ISIN Code\nFoo Ltd,Capital Goods,FOO,EQ,INE000\nBar Ltd,Healthcare,BAR,EQ,INE001\n"
    rows = parse_nse_csv(text)
    assert rows == [("FOO", "Capital Goods"), ("BAR", "Healthcare")]

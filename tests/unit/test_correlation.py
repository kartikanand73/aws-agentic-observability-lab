from shared.correlation import correlation_id_for_message, correlation_id_for_object


def test_same_object_version_gives_same_id():
    assert correlation_id_for_object("b", "k", "v") == correlation_id_for_object("b", "k", "v")


def test_id_is_pinned():
    """A change here would make already-ingested objects look new."""
    assert correlation_id_for_object("b", "k", "v") == "edcd073d-b700-5a62-b752-9a50be107913"


def test_each_field_matters_and_boundaries_are_unambiguous():
    ids = {
        correlation_id_for_object("b", "k", "v"),
        correlation_id_for_object("b", "k", "v2"),
        correlation_id_for_object("b", "k2", "v"),
        correlation_id_for_object("bk", "", "v"),
        correlation_id_for_message("b"),
    }
    assert len(ids) == 5

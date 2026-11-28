import neeko


def test_package_imports_and_declares_a_version() -> None:
    assert neeko.__version__ == "0.1.0"

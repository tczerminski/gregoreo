from gregoreo.infrastructure.cursor import FileCursor


def test_missing_file_means_nothing_delivered(tmp_path):
    assert FileCursor(tmp_path / "wal.bin.cursor").load() is None


def test_save_then_load_survives_a_new_instance(tmp_path):
    path = tmp_path / "wal.bin.cursor"
    FileCursor(path).save(-1)
    assert FileCursor(path).load() == -1
    FileCursor(path).save(4096)
    assert FileCursor(path).load() == 4096


def test_save_leaves_no_temporary_file(tmp_path):
    FileCursor(tmp_path / "wal.bin.cursor").save(7)
    assert [p.name for p in tmp_path.iterdir()] == ["wal.bin.cursor"]

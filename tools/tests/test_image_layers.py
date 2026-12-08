import importlib.util
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("build_image", Path(__file__).parents[1] / "build-image.py")
builder = importlib.util.module_from_spec(spec)
spec.loader.exec_module(builder)


class ImageDifference(unittest.TestCase):
    def test_directory_replaced_by_symlink_cannot_write_through_to_the_host(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            base, changed, output, outside = [root / name for name in ["base", "changed", "output", "outside"]]
            for path in [base, changed, output, outside]:
                path.mkdir()
            (base / "replaced").mkdir()
            (base / "replaced" / "protected").write_text("old")
            (outside / "protected").write_text("host")
            (changed / "replaced").symlink_to(outside)
            with patch.object(builder.os, "mknod") as mknod:
                builder.difference(base, changed, output)
                mknod.assert_not_called()
            self.assertEqual((outside / "protected").read_text(), "host")
            self.assertTrue((output / "replaced").is_symlink())

    def test_layer_contains_changed_bytes_and_metadata_but_omits_unchanged_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            base, changed, output = [root / name for name in ["base", "changed", "output"]]
            for path in [base, changed, output]:
                path.mkdir()
            for path in [base, changed]:
                (path / "unchanged").write_text("same")
                (path / "updated").write_text("before")
                (path / "mode").write_text("same")
            (changed / "updated").write_text("after")
            (changed / "mode").chmod(0o700)
            builder.difference(base, changed, output)
            self.assertFalse((output / "unchanged").exists())
            self.assertEqual((output / "updated").read_text(), "after")
            self.assertEqual((output / "mode").stat().st_mode & 0o777, 0o700)


if __name__ == "__main__":
    unittest.main()

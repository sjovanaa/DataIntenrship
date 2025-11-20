import unittest
from unittest.mock import patch
import os

from src.lambda_copy import lambda_handler, copy_file

class TestLambdaCopy(unittest.TestCase):

    @patch("src.lambda_copy.copy_file")
    @patch("src.lambda_copy.s3")
    def test_lambda_handler_two_files(self, mock_s3, mock_copy_file):
        """Test lambda handler with 2 files"""
        mock_copy_file.side_effect = lambda *args, **kwargs: 1
        mock_s3.get_paginator.return_value.paginate.return_value = [
            {"Contents": [{"Key": "folder/city/file1.csv"}, {"Key": "folder/city/file2.csv"}]}
        ]

        os.environ["SOURCE_BUCKET"] = "source-bucket"
        os.environ["DEST_BUCKET"] = "dest-bucket"
        os.environ["FOLDER_NAME"] = "folder"
        os.environ["CITY"] = "city"

        result = lambda_handler({}, None)
        self.assertEqual(result["files_copied"], 2)

    @patch("src.lambda_copy.copy_file")
    @patch("src.lambda_copy.s3")
    def test_lambda_handler_no_files(self, mock_s3, mock_copy_file):
        """Test lambda handler with no files"""
        mock_copy_file.side_effect = lambda *args, **kwargs: 1
        mock_s3.get_paginator.return_value.paginate.return_value = [{}]  # prazna Contents

        os.environ["SOURCE_BUCKET"] = "source-bucket"
        os.environ["DEST_BUCKET"] = "dest-bucket"
        os.environ["FOLDER_NAME"] = "folder"
        os.environ["CITY"] = "city"

        result = lambda_handler({}, None)
        self.assertEqual(result["files_copied"], 0)

    def test_copy_file_key_replacement(self):
        """Test copy_file key replacement logic"""
        from src.lambda_copy import copy_file
        with patch("src.lambda_copy.s3") as mock_s3:
            mock_s3.copy_object.return_value = {}
            result = copy_file("src-bucket", "dest-bucket", "folder/city/", "folder/city/", "folder/city/file.csv")
            self.assertEqual(result, 1)
            mock_s3.copy_object.assert_called_once_with(
                Bucket="dest-bucket",
                CopySource={"Bucket": "src-bucket", "Key": "folder/city/file.csv"},
                Key="folder/city/file.csv"
            )

if __name__ == "__main__":
    unittest.main()

"""
Tests for Polaris Catalog namespace implementation.
"""

import unittest
from unittest.mock import MagicMock, patch

from lance_namespace_impls.polaris import (
    PolarisNamespace,
    PolarisNamespaceConfig,
)
from lance_namespace_impls.rest_client import (
    RestClientException,
    NamespaceNotFoundException,
    NamespaceAlreadyExistsException,
    TableNotFoundException,
    TableAlreadyExistsException,
    InvalidInputException,
)
from lance_namespace_urllib3_client.models import (
    ListNamespacesRequest,
    CreateNamespaceRequest,
    DescribeNamespaceRequest,
    DropNamespaceRequest,
    ListTablesRequest,
    DeclareTableRequest,
    DescribeTableRequest,
    DeregisterTableRequest,
)


class TestPolarisNamespaceConfig(unittest.TestCase):
    """Test Polaris namespace configuration."""

    def test_config_initialization(self):
        """Test configuration initialization with required properties."""
        properties = {
            "polaris.endpoint": "https://polaris.example.com",
            "polaris.root": "/data/lance",
            "polaris.auth_token": "test_token",
        }

        config = PolarisNamespaceConfig(properties)

        self.assertEqual(config.endpoint, "https://polaris.example.com")
        self.assertEqual(config.root, "/data/lance")
        self.assertEqual(config.auth_token, "test_token")

    def test_config_defaults(self):
        """Test configuration with default values."""
        properties = {"polaris.endpoint": "https://polaris.example.com"}

        config = PolarisNamespaceConfig(properties)

        self.assertEqual(config.root, "/tmp/lance")
        self.assertIsNone(config.auth_token)
        self.assertEqual(config.connect_timeout, 10000)
        self.assertEqual(config.read_timeout, 30000)
        self.assertEqual(config.max_retries, 3)

    def test_config_missing_endpoint(self):
        """Test configuration fails without endpoint."""
        properties = {}

        with self.assertRaises(ValueError) as context:
            PolarisNamespaceConfig(properties)

        self.assertIn("polaris.endpoint", str(context.exception))

    def test_get_full_api_url(self):
        """Test API URL generation."""
        properties = {"polaris.endpoint": "https://polaris.example.com/"}
        config = PolarisNamespaceConfig(properties)

        self.assertEqual(
            config.get_full_api_url(), "https://polaris.example.com/api/catalog"
        )


class TestPolarisNamespace(unittest.TestCase):
    """Test Polaris namespace implementation."""

    def setUp(self):
        """Set up test fixtures."""
        self.properties = {
            "polaris.endpoint": "https://polaris.example.com",
            "polaris.root": "/data/lance",
        }

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_namespace_id(self, mock_rest_client_class):
        """Test namespace ID generation."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        namespace = PolarisNamespace(**self.properties)
        ns_id = namespace.namespace_id()

        self.assertIn("PolarisNamespace", ns_id)
        self.assertIn("polaris.example.com", ns_id)

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_list_namespaces_catalog_level(self, mock_rest_client_class):
        """Test listing namespaces at catalog level."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.get.return_value = {"namespaces": [["ns1"], ["ns2"], ["ns3"]]}

        namespace = PolarisNamespace(**self.properties)

        request = ListNamespacesRequest()
        request.id = ["test_catalog"]

        response = namespace.list_namespaces(request)

        self.assertEqual(
            sorted(response.namespaces),
            ["ns1", "ns2", "ns3"],
        )
        mock_client.get.assert_called_once_with(
            "/v1/test_catalog/namespaces", params=None
        )

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_list_namespaces_nested(self, mock_rest_client_class):
        """Test listing nested namespaces."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.get.return_value = {
            "namespaces": [["parent", "child1"], ["parent", "child2"]]
        }

        namespace = PolarisNamespace(**self.properties)

        request = ListNamespacesRequest()
        request.id = ["test_catalog", "parent"]

        response = namespace.list_namespaces(request)

        self.assertEqual(
            sorted(response.namespaces),
            ["child1", "child2"],
        )
        mock_client.get.assert_called_once_with(
            "/v1/test_catalog/namespaces", params={"parent": "parent"}
        )

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_list_namespaces_multi_level_parent_with_pages(
        self, mock_rest_client_class
    ):
        """Nested parents are joined by 0x1F and every page is read."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client
        mock_client.get.side_effect = [
            {"namespaces": [["a", "b", "c1"]], "next-page-token": "t1"},
            {"namespaces": [["a", "b", "c2"]], "next-page-token": None},
        ]

        namespace = PolarisNamespace(**self.properties)
        request = ListNamespacesRequest()
        request.id = ["test_catalog", "a", "b"]

        response = namespace.list_namespaces(request)

        self.assertEqual(sorted(response.namespaces), ["c1", "c2"])
        self.assertEqual(
            mock_client.get.call_args_list[1].kwargs["params"],
            {"parent": "a\x1fb", "pageToken": "t1"},
        )

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_describe_table_nested_namespace_path(self, mock_rest_client_class):
        """Nested namespace levels are encoded with %1F in the URL path."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client
        mock_client.get.return_value = {
            "table": {
                "name": "t",
                "format": "lance",
                "base-location": "s3://bucket/a/b/t.lance",
                "properties": {},
            }
        }

        namespace = PolarisNamespace(**self.properties)
        request = DescribeTableRequest()
        request.id = ["test_catalog", "a", "b", "t"]

        response = namespace.describe_table(request)

        self.assertEqual(response.location, "s3://bucket/a/b/t.lance")
        mock_client.get.assert_called_once_with(
            "/polaris/v1/test_catalog/namespaces/a%1Fb/generic-tables/t"
        )

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_create_namespace(self, mock_rest_client_class):
        """Test creating a namespace."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.post.return_value = {"properties": {"key": "value"}}

        namespace = PolarisNamespace(**self.properties)

        request = CreateNamespaceRequest()
        request.id = ["test_catalog", "test_namespace"]
        request.properties = {"key": "value"}

        response = namespace.create_namespace(request)

        self.assertEqual(response.properties, {"key": "value"})
        mock_client.post.assert_called_once_with(
            "/v1/test_catalog/namespaces",
            {"namespace": ["test_namespace"], "properties": {"key": "value"}},
        )

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_create_namespace_already_exists(self, mock_rest_client_class):
        """Test creating a namespace that already exists."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.post.side_effect = RestClientException(
            status_code=409, response_body="Conflict"
        )

        namespace = PolarisNamespace(**self.properties)

        request = CreateNamespaceRequest()
        request.id = ["test_catalog", "existing_namespace"]

        with self.assertRaises(NamespaceAlreadyExistsException):
            namespace.create_namespace(request)

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_describe_namespace(self, mock_rest_client_class):
        """Test describing a namespace."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.get.return_value = {"properties": {"key": "value"}}

        namespace = PolarisNamespace(**self.properties)

        request = DescribeNamespaceRequest()
        request.id = ["test_catalog", "test_namespace"]

        response = namespace.describe_namespace(request)

        self.assertEqual(response.properties, {"key": "value"})
        mock_client.get.assert_called_once_with(
            "/v1/test_catalog/namespaces/test_namespace"
        )

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_describe_namespace_not_found(self, mock_rest_client_class):
        """Test describing a namespace that doesn't exist."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.get.side_effect = RestClientException(
            status_code=404, response_body="Not found"
        )

        namespace = PolarisNamespace(**self.properties)

        request = DescribeNamespaceRequest()
        request.id = ["test_catalog", "nonexistent"]

        with self.assertRaises(NamespaceNotFoundException):
            namespace.describe_namespace(request)

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_drop_namespace(self, mock_rest_client_class):
        """Test dropping a namespace."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        namespace = PolarisNamespace(**self.properties)

        request = DropNamespaceRequest()
        request.id = ["test_catalog", "test_namespace"]

        response = namespace.drop_namespace(request)

        self.assertIsNotNone(response)
        mock_client.delete.assert_called_once_with(
            "/v1/test_catalog/namespaces/test_namespace"
        )

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_drop_namespace_not_found(self, mock_rest_client_class):
        """Test dropping a namespace that doesn't exist returns success."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.delete.side_effect = RestClientException(
            status_code=404, response_body="Not found"
        )

        namespace = PolarisNamespace(**self.properties)

        request = DropNamespaceRequest()
        request.id = ["test_catalog", "nonexistent"]

        response = namespace.drop_namespace(request)

        self.assertIsNotNone(response)

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_list_tables(self, mock_rest_client_class):
        """Test listing tables in a namespace."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.get.return_value = {
            "identifiers": [
                {"name": "table1"},
                {"name": "table2"},
                {"name": "table3"},
            ]
        }

        namespace = PolarisNamespace(**self.properties)

        request = ListTablesRequest()
        request.id = ["test_catalog", "test_namespace"]

        response = namespace.list_tables(request)

        self.assertEqual(sorted(response.tables), ["table1", "table2", "table3"])
        self.assertEqual(
            mock_client.get.call_args.args[0],
            "/polaris/v1/test_catalog/namespaces/test_namespace/generic-tables",
        )
        mock_client.get.assert_called_once()

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_declare_table(self, mock_rest_client_class):
        """Test declaring a table."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.post.return_value = {}

        namespace = PolarisNamespace(**self.properties)

        request = DeclareTableRequest()
        request.id = ["test_catalog", "test_namespace", "test_table"]
        request.location = None

        response = namespace.declare_table(request)

        self.assertEqual(
            response.location, "/data/lance/test_catalog/test_namespace/test_table"
        )
        mock_client.post.assert_called_once()

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_declare_table_with_location(self, mock_rest_client_class):
        """Test declaring a table with custom location."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.post.return_value = {}

        namespace = PolarisNamespace(**self.properties)

        request = DeclareTableRequest()
        request.id = ["test_catalog", "test_namespace", "test_table"]
        request.location = "/custom/path/test_table"

        response = namespace.declare_table(request)

        self.assertEqual(response.location, "/custom/path/test_table")
        mock_client.post.assert_called_once_with(
            "/polaris/v1/test_catalog/namespaces/test_namespace/generic-tables",
            {
                "name": "test_table",
                "format": "lance",
                "base-location": "/custom/path/test_table",
                "properties": {"table_type": "lance"},
            },
        )

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_declare_table_already_exists(self, mock_rest_client_class):
        """Test declaring a table that already exists."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.post.side_effect = RestClientException(
            status_code=409, response_body="Conflict"
        )

        namespace = PolarisNamespace(**self.properties)

        request = DeclareTableRequest()
        request.id = ["test_catalog", "test_namespace", "existing_table"]

        with self.assertRaises(TableAlreadyExistsException):
            namespace.declare_table(request)

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_describe_table(self, mock_rest_client_class):
        """Test describing a table."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.get.return_value = {
            "table": {
                "format": "lance",
                "base-location": "/data/lance/ns/table",
                "properties": {"key": "value"},
            }
        }

        namespace = PolarisNamespace(**self.properties)

        request = DescribeTableRequest()
        request.id = ["test_catalog", "test_namespace", "test_table"]

        response = namespace.describe_table(request)

        self.assertEqual(response.location, "/data/lance/ns/table")
        self.assertEqual(response.properties, {"key": "value"})
        self.assertFalse(response.managed_versioning)
        mock_client.get.assert_called_once_with(
            "/polaris/v1/test_catalog/namespaces/test_namespace/generic-tables/test_table"
        )

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_describe_table_not_lance(self, mock_rest_client_class):
        """Test describing a table that is not a Lance table."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.get.return_value = {
            "table": {
                "format": "iceberg",
                "base-location": "/data/iceberg/ns/table",
                "properties": {},
            }
        }

        namespace = PolarisNamespace(**self.properties)

        request = DescribeTableRequest()
        request.id = ["test_catalog", "test_namespace", "test_table"]

        with self.assertRaises(InvalidInputException):
            namespace.describe_table(request)

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_describe_table_not_found(self, mock_rest_client_class):
        """Test describing a table that doesn't exist."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.get.side_effect = RestClientException(
            status_code=404, response_body="Not found"
        )

        namespace = PolarisNamespace(**self.properties)

        request = DescribeTableRequest()
        request.id = ["test_catalog", "test_namespace", "nonexistent"]

        with self.assertRaises(TableNotFoundException):
            namespace.describe_table(request)

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_deregister_table(self, mock_rest_client_class):
        """Test deregistering a table."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.get.return_value = {
            "table": {
                "format": "lance",
                "base-location": "/data/lance/ns/table",
            }
        }

        namespace = PolarisNamespace(**self.properties)

        request = DeregisterTableRequest()
        request.id = ["test_catalog", "test_namespace", "test_table"]

        response = namespace.deregister_table(request)

        self.assertEqual(response.location, "/data/lance/ns/table")
        mock_client.get.assert_called_once_with(
            "/polaris/v1/test_catalog/namespaces/test_namespace/generic-tables/test_table"
        )
        mock_client.delete.assert_called_once_with(
            "/polaris/v1/test_catalog/namespaces/test_namespace/generic-tables/test_table"
        )

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_deregister_table_not_found(self, mock_rest_client_class):
        """Test deregistering a table that doesn't exist."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        mock_client.get.side_effect = RestClientException(
            status_code=404, response_body="Not found"
        )

        namespace = PolarisNamespace(**self.properties)

        request = DeregisterTableRequest()
        request.id = ["test_catalog", "test_namespace", "nonexistent"]

        with self.assertRaises(TableNotFoundException):
            namespace.deregister_table(request)

    @patch("lance_namespace_impls.polaris.RestClient")
    def test_close(self, mock_rest_client_class):
        """Test closing the namespace."""
        mock_client = MagicMock()
        mock_rest_client_class.return_value = mock_client

        namespace = PolarisNamespace(**self.properties)
        namespace.close()

        mock_client.close.assert_called_once()

    def test_invalid_table_id(self):
        """Test that table operations fail with invalid identifiers."""
        namespace = PolarisNamespace(**self.properties)

        request = DeclareTableRequest()
        request.id = ["catalog", "only_namespace"]  # Missing table name

        with self.assertRaises(InvalidInputException):
            namespace.declare_table(request)

    def test_invalid_namespace_id(self):
        """Test that namespace operations fail with invalid identifiers."""
        namespace = PolarisNamespace(**self.properties)

        request = CreateNamespaceRequest()
        request.id = ["only_catalog"]  # Missing namespace level

        with self.assertRaises(InvalidInputException):
            namespace.create_namespace(request)


if __name__ == "__main__":
    unittest.main()

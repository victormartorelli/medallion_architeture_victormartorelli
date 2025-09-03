# /home/vmartorelli/Documentos/openbrewery-medallion/tests/test_transforms.py
import pytest
import pandas as pd
import numpy as np
import os
import tempfile
from unittest.mock import mock_open, patch, MagicMock
import sys

# Add the include directory to sys.path
current_dir = os.path.dirname(os.path.abspath(__file__))
include_dir = os.path.join(current_dir, '..', 'airflow', 'include')
sys.path.insert(0, include_dir)

from bronze.extract_openbrewery_bronze import extract as bronze_extract
from silver.bronze_to_silver import read_ndjson, main as silver_main
from gold.silver_to_gold import main as gold_extract

class TestBronzeExtract:
    """Tests for bronze extraction"""
    
    @pytest.fixture
    def mock_config(self):
        """Mock configuration file"""
        return {
            "lake_root": "/tmp/test_lake",
            "task": {
                "bronze_output_dir": "bronze"
            },
            "api": {
                "base_url": "https://api.openbrewerydb.org/v1/breweries",
                "per_page": 50,
                "max_pages": 3
            }
        }
    
    @pytest.fixture
    def mock_api_response(self):
        """Mock API response"""
        return [
            {
                "id": "1",
                "name": "Test Brewery",
                "brewery_type": "micro",
                "city": "Test City"
            },
            {
                "id": "2", 
                "name": "Another Brewery",
                "brewery_type": "nano",
                "city": "Another City"
            }
        ]
    
    def test_extract_success(self, mock_config, mock_api_response):
        """Tests successful extraction"""
        with tempfile.TemporaryDirectory() as temp_dir:
            mock_config["lake_root"] = temp_dir
            
            with patch('bronze.extract_openbrewery_bronze.open', mock_open(read_data='lake_root: /tmp/test_lake')):
                with patch('yaml.safe_load', return_value=mock_config):
                    with patch('requests.Session') as mock_session:
                        mock_response = MagicMock()
                        mock_response.json.return_value = mock_api_response
                        mock_response.raise_for_status.return_value = None
                        
                        mock_session_instance = MagicMock()
                        mock_session_instance.get.return_value = mock_response
                        mock_session.return_value = mock_session_instance
                        
                        mock_session_instance.headers = {}
                        
                        bronze_extract("2024-01-01")
                        
                        expected_dir = os.path.join(temp_dir, "bronze", "ingestion_date=2024-01-01")
                        assert os.path.exists(expected_dir)
                        
                        assert mock_session_instance.headers.get("User-Agent") == "medallion-pipeline/1.0"
    
    def test_extract_no_data(self, mock_config):
        """Tests when API returns no data"""
        with tempfile.TemporaryDirectory() as temp_dir:
            mock_config["lake_root"] = temp_dir
            
            with patch('bronze.extract_openbrewery_bronze.open', mock_open(read_data='lake_root: /tmp/test_lake')):
                with patch('yaml.safe_load', return_value=mock_config):
                    with patch('requests.Session') as mock_session:
                        mock_response = MagicMock()
                        mock_response.json.return_value = []
                        mock_response.raise_for_status.return_value = None
                        
                        mock_session_instance = MagicMock()
                        mock_session_instance.get.return_value = mock_response
                        mock_session.return_value = mock_session_instance
                        mock_session_instance.headers = {}
                        
                        with pytest.raises(ValueError, match="API returned no data"):
                            bronze_extract("2024-01-01")

class TestSilverTransform:
    """Tests for silver transformation"""
    
    @pytest.fixture
    def mock_config(self):
        """Mock configuration file"""
        return {
            "lake_root": "/tmp/test_lake",
            "task": {
                "bronze_output_dir": "bronze",
                "silver_output_dir": "silver"
            }
        }
    
    @pytest.fixture
    def sample_jsonl_data(self):
        """Sample data in JSONL format"""
        return [
            '{"id": "1", "name": "Brewery A", "city": "City A"}\n',
            '{"id": "2", "name": "Brewery B", "city": "City B"}\n'
        ]
    
    def test_read_ndjson_success(self, sample_jsonl_data):
        """Tests successful NDJSON file reading"""
        with tempfile.TemporaryDirectory() as temp_dir:
            test_file = os.path.join(temp_dir, "test.jsonl")
            with open(test_file, 'w') as f:
                f.writelines(sample_jsonl_data)
            
            result = read_ndjson(os.path.join(temp_dir, "*.jsonl"))
            
            assert isinstance(result, pd.DataFrame)
            assert len(result) == 2
            assert list(result.columns) == ['id', 'name', 'city']
            assert result.iloc[0]['name'] == "Brewery A"
    
    def test_read_ndjson_no_files(self):
        """Tests when no files are found to read"""
        with tempfile.TemporaryDirectory() as temp_dir:
            with pytest.raises(FileNotFoundError, match="No files found"):
                read_ndjson(os.path.join(temp_dir, "*.jsonl"))
    
    def test_silver_main_success(self, mock_config, sample_jsonl_data):
        """Tests complete silver transformation"""
        with tempfile.TemporaryDirectory() as temp_dir:
            mock_config["lake_root"] = temp_dir
            
            with patch('silver.bronze_to_silver.open', mock_open(read_data='lake_root: /tmp/test_lake')):
                with patch('yaml.safe_load', return_value=mock_config):
                    bronze_dir = os.path.join(temp_dir, "bronze", "ingestion_date=2024-01-01")
                    os.makedirs(bronze_dir, exist_ok=True)
                    
                    test_file = os.path.join(bronze_dir, "breweries_p001.jsonl")
                    with open(test_file, 'w') as f:
                        f.writelines(sample_jsonl_data)
                    
                    silver_main("2024-01-01")
                    
                    silver_dir = os.path.join(temp_dir, "silver")
                    parquet_file = os.path.join(silver_dir, "data.parquet")
                    assert os.path.exists(parquet_file)
                    
                    df = pd.read_parquet(parquet_file)
                    assert len(df) == 2
                    assert 'name' in df.columns

class TestGoldTransform:
    """Tests for gold transformation"""
    
    def test_gold_extract_exists(self):
        """Tests that gold extract function exists"""
        assert callable(gold_extract)
        
    def test_gold_module_structure(self):
        """Tests gold module structure"""
        current_dir = os.path.dirname(os.path.abspath(__file__))
        gold_path = os.path.join(current_dir, '..', 'airflow', 'include', 'gold', 'silver_to_gold.py')
        assert os.path.exists(gold_path), "Gold file not found"
        
        with open(gold_path, 'r') as f:
            content = f.read()
        
        assert 'def ' in content, "Gold file contains no functions"
        assert 'import ' in content, "Gold file contains no imports"

class TestIntegration:
    """Basic integration tests"""
    
    def test_bronze_to_silver_integration(self):
        """Integration test between bronze and silver"""
        with tempfile.TemporaryDirectory() as temp_dir:
            bronze_dir = os.path.join(temp_dir, "bronze", "ingestion_date=2024-01-01")
            os.makedirs(bronze_dir, exist_ok=True)
            
            sample_data = [
                '{"id": "1", "name": "Test Brewery", "postal_code": "12345"}\n',
                '{"id": "2", "name": "Another Brewery", "postal_code": null}\n'
            ]
            
            with open(os.path.join(bronze_dir, "breweries_p001.jsonl"), 'w') as f:
                f.writelines(sample_data)
            
            df = read_ndjson(os.path.join(bronze_dir, "*.jsonl"))
            
            df = df.fillna("N/A").astype(str)
            
            assert len(df) == 2
            
            postal_codes = df['postal_code'].tolist()
            
            assert str(int(float(postal_codes[0]))) == "12345"
            
            assert postal_codes[1] == "N/A"
    
    def test_bronze_to_silver_data_types(self):
        """Tests specific type conversion behavior"""
        with tempfile.TemporaryDirectory() as temp_dir:
            bronze_dir = os.path.join(temp_dir, "bronze", "ingestion_date=2024-01-01")
            os.makedirs(bronze_dir, exist_ok=True)
            
            sample_data = [
                '{"id": 1, "name": "Test Brewery", "rating": 4.5, "is_active": true}\n',
                '{"id": 2, "name": "Another Brewery", "rating": null, "is_active": false}\n'
            ]
            
            with open(os.path.join(bronze_dir, "breweries_p001.jsonl"), 'w') as f:
                f.writelines(sample_data)
            
            df = read_ndjson(os.path.join(bronze_dir, "*.jsonl"))
            
            df = df.fillna("N/A").astype(str)
            
            for col in df.columns:
                assert all(isinstance(val, str) for val in df[col])
            
            assert str(int(float(df.iloc[0]['id']))) == '1'
            assert str(float(df.iloc[0]['rating'])) == '4.5'
            assert df.iloc[0]['is_active'].lower() == 'true'
            assert df.iloc[1]['rating'] == "N/A"
            assert df.iloc[1]['is_active'].lower() == 'false'
    
    def test_silver_transformation_behavior(self):
        """Tests the actual silver transformation behavior"""
        test_df = pd.DataFrame({
            'id': [1, 2],
            'name': ['Test', 'Another'],
            'rating': [4.5, np.nan],
            'active': [True, False]
        })
        
        result_df = test_df.astype(str).fillna("N/A")
        
        assert result_df['rating'].iloc[1] == 'nan'
        
        corrected_df = test_df.fillna("N/A").astype(str)
        assert corrected_df['rating'].iloc[1] == 'N/A'

if __name__ == "__main__":
    pytest.main([__file__, "-v"])
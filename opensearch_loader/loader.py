"""Main loader orchestration logic."""

import json
import logging
import time
import os
import yaml
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from contextvars import copy_context
from copy import deepcopy
from datetime import datetime
from typing import Dict, Any, List, Optional
from pathlib import Path
from collections import defaultdict

from .config import Config, load_index_spec
from .memgraph_client import MemgraphClient
from .opensearch_client import OpenSearchClient

logger = logging.getLogger("OpenSearchLoader")

# 
OPENSEARCH_BATCH_BYTE_LIMIT = 15 * 1024 * 1024


class Loader:
    """Main loader that orchestrates data synchronization."""
    
    def __init__(self, config: Config, query_pool=None):
        """Initialize loader with configuration.
        
        Args:
            config: Configuration object
        """
        self.config = config
        
        # Initialize Memgraph client
        mg_config = config.get_memgraph_config()
        self._query_pool = query_pool
        self._shared_writer = None
        if query_pool is not None:
            from .process_pipeline import ProcessQueries
            self.memgraph = ProcessQueries(query_pool)
        else:
            self.memgraph = MemgraphClient(
                host=mg_config.get('host', 'localhost'),
                port=mg_config.get('port', 7687),
                username=mg_config.get('username'),
                password=mg_config.get('password')
            )
        
        # Initialize OpenSearch client
        os_config = config.get_opensearch_config()
        host = os_config.get('host', 'http://localhost:9200')
        try:
            self.opensearch = OpenSearchClient(
                host=host,
                use_ssl=os_config.get('use_ssl', False),
                verify_certs=os_config.get('verify_certs', False),
                username=os_config.get('username'),
                password=os_config.get('password')
            )
        
        except Exception:
            self.memgraph.close()
            raise

        # Statistics tracking
        self.index_stats: List[Dict[str, Any]] = []
        # Query timing: key is "index:query_name", value is list of execution times
        self.query_timings: Dict[str, List[float]] = defaultdict(list)
        
        # Model instance (initialized if model_files are configured)
        self.model = None
    
    def close(self):
        """Close all client connections."""
        try:
            self.memgraph.close()
        finally:
            self.opensearch.client.close()
    
    def _format_time(self, seconds: float) -> str:
        """Format seconds into minutes:seconds format.
        
        Args:
            seconds: Time in seconds
            
        Returns:
            Formatted string like "2m 35s" or "45s"
        """
        if seconds < 0:
            return "N/A"
        
        minutes = int(seconds // 60)
        secs = int(seconds % 60)
        
        if minutes > 0:
            return f"{minutes}m {secs}s"
        else:
            return f"{secs}s"
    
    def _truncate_query(self, query: str, max_length: int = 200) -> str:
        """Truncate a query string for logging purposes.
        
        Args:
            query: The query string to truncate
            max_length: Maximum length before truncation (default: 200)
            
        Returns:
            Truncated query string with '...' suffix if truncated
        """
        # Normalize whitespace (collapse multiple spaces/newlines to single space)
        normalized = ' '.join(query.split())
        if len(normalized) <= max_length:
            return normalized
        return normalized[:max_length] + '...'
    
    def load(self):
        if self.config.get('process_pipeline', False) or self.config.get('process_write_queue', False) or self.config.get('task_kafka', False) or self.config.get('merge_writes', False):
            from .process_pipeline import load_with_processes
            return load_with_processes(self)
        return self._load()

    def _load(self):
        """Load data from Memgraph to OpenSearch."""
        # Load index specification
        index_spec_file = self.config.get_index_spec_file()
        if not index_spec_file:
            raise ValueError("index_spec_file not specified in configuration")
        
        if not Path(index_spec_file).exists():
            raise FileNotFoundError(f"Index specification file not found: {index_spec_file}")
        
        index_spec = load_index_spec(index_spec_file)
        indices = index_spec.get('indices', [])
        
        if not indices:
            raise ValueError("No indices defined in specification file")
        
        # Filter indices based on selected_indices configuration
        # If selected_indices is None or empty list, process all indices
        # This filtering applies to ALL index types: query-based, about_file, and model indices
        selected_indices = self.config.get_selected_indices()
        if selected_indices:
            # Trim all selected index names (defensive trimming)
            selected_set = {name.strip() for name in selected_indices if name}
            
            # Create a map of index_name to index_config for efficient lookup
            index_map = {}
            for index_config in indices:
                index_name = index_config.get('index_name')
                if index_name:
                    # Trim index name for comparison
                    trimmed_name = index_name.strip()
                    index_map[trimmed_name] = index_config
            
            # Check for selected indices that don't exist and log warnings
            for selected_name in selected_set:
                if selected_name not in index_map:
                    logger.warning(f"Selected index '{selected_name}' does not exist in indices file. Skipping.")
            
            # Filter indices to only those in selected_set
            # This applies to all index types (query-based, about_file, model)
            filtered_indices = [index_config for index_config in indices 
                              if index_config.get('index_name', '').strip() in selected_set]
            
            if not filtered_indices:
                logger.warning("No valid indices found after filtering. Nothing to process.")
                return
            
            logger.info(f"Filtering enabled: {len(selected_set)} index(es) selected, {len(filtered_indices)} will be processed")
            indices = filtered_indices
        else:
            logger.info(f"Processing all {len(indices)} indices")
        
        # Initialize model if model_files are configured AND there are model indices to process
        model_files = self.config.get_model_files()
        if model_files:
            # Check if any of the filtered indices are model type
            has_model_indices = any(
                index_config.get('type') == 'model' 
                for index_config in indices
            )
            if has_model_indices:
                self.read_model(model_files)
            else:
                logger.debug("Model files configured but no model indices in selected/filtered indices, skipping model initialization")
        
        index_workers = self.config.get('index_workers', 1)
        if isinstance(index_workers, bool) or not isinstance(index_workers, int) or index_workers < 1:
            raise ValueError('index_workers must be a positive integer')
        if index_workers > 1 and len(indices) > 1 and (
                not selected_indices or self.config.get('process_pipeline', False)):
            self._load_indices_parallel(indices, index_workers)
            return

        start_time = time.time()
        
        # Process each index
        for index_config in indices:
            index_name = index_config.get('index_name', 'unknown')
            index_start_time = time.time()
            
            try:
                document_count = self._process_index(index_config)
                index_end_time = time.time()
                index_duration = index_end_time - index_start_time
                
                # Record successful index statistics
                self.index_stats.append({
                    'index_name': index_name,
                    'document_count': document_count,
                    'duration': index_duration,
                    'error': False
                })
            except Exception as e:
                if self.config.get('parallel_writes', False) or self.config.get('process_pipeline', False):
                    raise
                index_end_time = time.time()
                index_duration = index_end_time - index_start_time
                error_occurred = True
                logger.error(f"Error processing index {index_name}: {e}. Skipping to next index.")
                
                # Record failed index statistics
                self.index_stats.append({
                    'index_name': index_name,
                    'document_count': 'ERROR',
                    'duration': index_duration,
                    'error': True
                })
                continue
        
        total_time = time.time() - start_time
        
        # Print and save summary
        self._print_summary(total_time)
        
        # Save query timings
        self._save_query_timings()
    
    def _load_indices_parallel(self, indices, workers):
        """Run independent indexes with isolated clients and parent-owned summaries."""
        names = [spec.get('index_name', '').strip() for spec in indices]
        if any(not name for name in names) or len(names) != len(set(names)):
            raise ValueError('Parallel index loading requires unique nonempty index names')
        started = time.monotonic()
        results = {}
        failures = []
        logger.info('Parallel index loading started: indexes=%s index_workers=%s', len(indices), workers)

        def run(spec):
            child = None
            begin = time.monotonic()
            error = None
            count = 'ERROR'
            timings = {}
            try:
                logger.info('Index worker connecting: %s', spec['index_name'])
                query_pool = getattr(self, '_query_pool', None)
                child = (Loader(deepcopy(self.config), query_pool=query_pool)
                         if query_pool is not None else Loader(deepcopy(self.config)))
                child._shared_writer = getattr(self, '_shared_writer', None)
                # Model handlers can use their own object without cross-thread state.
                if spec.get('type') == 'model':
                    child.model = deepcopy(self.model)
                logger.info('Index worker started: %s', spec['index_name'])
                count = child._process_index(deepcopy(spec))
            except Exception as exc:
                error = exc
                logger.exception('Index worker failed: %s', spec['index_name'])
            finally:
                if child is not None:
                    timings = dict(child.query_timings)
                    try:
                        child.close()
                    except Exception as exc:
                        error = error or exc
                        logger.exception('Index worker cleanup failed: %s', spec['index_name'])
            elapsed = time.monotonic() - begin
            logger.info('Index worker finished: %s status=%s wall=%.3fs',
                        spec['index_name'], 'failed' if error else 'completed', elapsed)
            return ({'index_name': spec['index_name'],
                     'document_count': 'ERROR' if error else count,
                     'duration': elapsed, 'error': error is not None}, timings, error)

        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix='index-loader') as pool:
            # Each task needs its own context: Prefect associates logs with the
            # flow run through context variables, not ordinary thread locals.
            futures = {pool.submit(copy_context().run, run, spec): i
                       for i, spec in enumerate(indices)}
            pending = set(futures)
            while pending:
                done, pending = wait(pending, timeout=30, return_when=FIRST_COMPLETED)
                for future in done:
                    stats, timings, error = future.result()
                    results[futures[future]] = stats
                    for key, values in timings.items():
                        self.query_timings[key].extend(values)
                    if error is not None:
                        failures.append((stats['index_name'], error))
                    logger.info('Index result received: %s status=%s wall=%.3fs',
                                stats['index_name'], 'failed' if error else 'completed', stats['duration'])
                logger.info('Parallel index progress: finished=%s/%s pending=%s elapsed=%.1fs',
                            len(results), len(indices), len(pending), time.monotonic() - started)
        self.index_stats.extend(results[i] for i in range(len(indices)))
        self._print_summary(time.monotonic() - started)
        self._save_query_timings()
        if failures:
            raise RuntimeError('Failed index loads: ' + ', '.join(name for name, _ in failures)) from failures[0][1]

    def _process_index(self, index_config: Dict[str, Any]) -> int:
        """Process a single index.
        
        Args:
            index_config: Index configuration dictionary
            
        Returns:
            Number of documents loaded
        """
        index_name = index_config.get('index_name')
        if not index_name:
            raise ValueError("index_name is required in index configuration")
        
        logger.info(f"Starting index: {index_name}")
        if getattr(self, '_shared_writer', None) is not None:
            original = self.opensearch
            previous = getattr(self, 'partition_mode', False)
            self.opensearch = self._shared_writer
            self.partition_mode = True
            try:
                result = self._process_index_serial(index_config)
                complete = getattr(type(self._shared_writer), 'complete', None)
                if complete is not None:
                    complete(self._shared_writer, index_name)
                return result
            finally:
                try:
                    drain = getattr(type(self._shared_writer), 'drain', None)
                    if drain is not None:
                        drain(self._shared_writer, index_name)
                finally:
                    self.opensearch = original
                    self.partition_mode = previous
        if self.config.get('parallel_writes', False):
            from .partitioned import load_partitioned
            return load_partitioned(self, index_config)
        return self._process_index_serial(index_config)

    def _process_index_serial(self, index_config: Dict[str, Any]) -> int:
        """Dispatch the index without installing another write wrapper."""
        index_type = index_config.get('type')
        if index_type == 'about_file':
            return self._process_about_file_index(index_config)
        if index_type == 'model':
            return self._process_model_index(index_config)
        return self._process_query_index(index_config)

    def _get_default_about_mapping(self) -> Dict[str, Any]:
        """Get default mapping for about file indices.
        
        Returns:
            Default mapping dictionary
        """
        return {
            'page': {'type': 'search_as_you_type'},
            'title': {'type': 'search_as_you_type'},
            'primaryContentImage': {'type': 'text'},
            'content': {'type': 'object'}
        }
    
    def _get_default_model_mapping(self, subtype: str) -> Dict[str, Any]:
        """Get default mapping for model indices based on subtype.
        
        Args:
            subtype: Model subtype ('node', 'property', or 'value')
            
        Returns:
            Default mapping dictionary
        """
        if subtype == 'node':
            return {
                'node': {'type': 'search_as_you_type'},
                'node_kw': {'type': 'keyword'}
            }
        elif subtype == 'property':
            return {
                'node': {'type': 'search_as_you_type'},
                'property': {'type': 'search_as_you_type'},
                'property_kw': {'type': 'keyword'},
                'property_description': {'type': 'search_as_you_type'},
                'property_required': {'type': 'search_as_you_type'},
                'property_type': {'type': 'search_as_you_type'}
            }
        elif subtype == 'value':
            return {
                'node': {'type': 'search_as_you_type'},
                'property': {'type': 'search_as_you_type'},
                'property_description': {'type': 'search_as_you_type'},
                'property_required': {'type': 'search_as_you_type'},
                'property_type': {'type': 'search_as_you_type'},
                'value': {'type': 'search_as_you_type'},
                'value_kw': {'type': 'keyword'}
            }
        else:
            # Unknown subtype, return empty mapping
            return {}
    
    def _parse_mapping(self, mapping_config: Dict[str, List[str]]) -> Dict[str, Dict[str, Any]]:
        """Convert grouped YAML format to OpenSearch mapping format.
        
        Converts a mapping where fields are grouped by type into OpenSearch's
        nested structure. Handles dot notation for nested properties.
        
        Args:
            mapping_config: Dictionary mapping type names to lists of field names
                Example: {'keyword': ['field1', 'content.title'], 'text': ['content.paragraph']}
            
        Returns:
            Dictionary in OpenSearch mapping format
                Example: {
                    'field1': {'type': 'keyword'},
                    'content': {
                        'type': 'object',
                        'properties': {
                            'title': {'type': 'keyword'},
                            'paragraph': {'type': 'text'}
                        }
                    }
                }
        
        Raises:
            ValueError: If mapping is empty or invalid
        """
        if not mapping_config:
            raise ValueError("Mapping configuration cannot be empty")
        
        # Valid OpenSearch field types
        valid_types = {'keyword', 'text', 'search_as_you_type', 'long', 'integer', 
                      'double', 'float', 'boolean', 'date', 'object'}
        
        result = {}
        nested_fields = {}  # Track nested properties by parent object
        
        # Process each type and its fields
        for field_type, fields in mapping_config.items():
            if not isinstance(fields, list):
                raise ValueError(f"Fields for type '{field_type}' must be a list")
            
            if field_type not in valid_types:
                raise ValueError(f"Invalid field type '{field_type}'. Valid types: {valid_types}")
            
            for field in fields:
                if not isinstance(field, str) or not field.strip():
                    raise ValueError(f"Field name must be a non-empty string, got: {field}")
                
                field = field.strip()
                
                # Check for duplicate fields
                if field in result or any(field in nested.get('fields', set()) for nested in nested_fields.values()):
                    raise ValueError(f"Duplicate field definition: '{field}'")
                
                # Check if this is a nested property (contains dot)
                if '.' in field:
                    # Parse nested property (e.g., "content.title" -> parent="content", prop="title")
                    parts = field.split('.')
                    if len(parts) != 2:
                        raise ValueError(f"Nested properties must use single-level dot notation (e.g., 'content.title'), got: '{field}'")
                    
                    parent_obj, prop_name = parts[0], parts[1]
                    
                    # Track nested properties
                    if parent_obj not in nested_fields:
                        nested_fields[parent_obj] = {'fields': set(), 'properties': {}}
                    
                    if prop_name in nested_fields[parent_obj]['fields']:
                        raise ValueError(f"Duplicate nested property: '{field}'")
                    
                    nested_fields[parent_obj]['fields'].add(prop_name)
                    nested_fields[parent_obj]['properties'][prop_name] = {'type': field_type}
                else:
                    # Top-level field
                    result[field] = {'type': field_type}
        
        # Add nested objects to result
        for parent_obj, nested_info in nested_fields.items():
            # Check if parent object conflicts with a top-level field
            if parent_obj in result:
                raise ValueError(f"Cannot have both top-level field '{parent_obj}' and nested properties under '{parent_obj}.*'")
            
            result[parent_obj] = {
                'type': 'object',
                'properties': nested_info['properties']
            }
        
        if not result:
            raise ValueError("Mapping must contain at least one field")
        
        return result
    
    def _validate_query_fields(self, index_name: str, documents: List[Dict[str, Any]], 
                              mapping: Dict[str, Dict[str, Any]]) -> bool:
        """Validate that all fields in query results have mappings defined.
        
        Args:
            index_name: Name of the index being validated
            documents: List of documents from query results (first page)
            mapping: Parsed mapping dictionary (from _parse_mapping)
            
        Returns:
            True if all fields are mapped, False otherwise
        """
        if not documents:
            return True  # No documents to validate
        
        # Collect all field names from documents
        all_fields = set()
        for doc in documents:
            all_fields.update(self._extract_field_names(doc))
        
        # Build a set of mapped field names (including nested properties)
        mapped_fields = set()
        nested_mappings = {}  # Track nested property mappings
        
        for field_name, field_config in mapping.items():
            if field_config.get('type') == 'object' and 'properties' in field_config:
                # This is a nested object - track its properties
                parent = field_name
                nested_mappings[parent] = set(field_config['properties'].keys())
                # Add parent object itself (objects are implicit)
                mapped_fields.add(parent)
            else:
                # Top-level field
                mapped_fields.add(field_name)
        
        # Check each field
        unmapped_fields = []
        for field in all_fields:
            if field in mapped_fields:
                continue  # Field is directly mapped
            
            # Check if it's a nested property (e.g., "content.title")
            if '.' in field:
                parts = field.split('.')
                if len(parts) == 2:
                    parent, prop = parts[0], parts[1]
                    if parent in nested_mappings and prop in nested_mappings[parent]:
                        continue  # Nested property is mapped
            
            # Field is not mapped
            unmapped_fields.append(field)
        
        if unmapped_fields:
            logger.error(f"Index {index_name}: Fields {unmapped_fields} returned by query but not found in mapping. Skipping index.")
            return False
        
        return True
    
    def _extract_field_names(self, doc: Dict[str, Any], prefix: str = '') -> set:
        """Recursively extract all field names from a document, including nested fields.
        
        Args:
            doc: Document dictionary
            prefix: Prefix for nested fields (used for recursion)
            
        Returns:
            Set of field names (using dot notation for nested fields)
        """
        field_names = set()
        
        for key, value in doc.items():
            field_name = f"{prefix}.{key}" if prefix else key
            field_names.add(field_name)
            
            # If value is a dict, recursively extract nested fields
            if isinstance(value, dict):
                nested_fields = self._extract_field_names(value, field_name)
                field_names.update(nested_fields)
            # If value is a list, check if it contains objects
            elif isinstance(value, list) and value:
                # Check first element to see if it's a dict
                if isinstance(value[0], dict):
                    nested_fields = self._extract_field_names(value[0], field_name)
                    field_names.update(nested_fields)
        
        return field_names
    
    def _process_about_file_index(self, index_config: Dict[str, Any]) -> int:
        """Process an about file index.
        
        Args:
            index_config: Index configuration dictionary
            
        Returns:
            Number of documents loaded
        """
        index_name = index_config.get('index_name')
        
        # Use provided mapping (parsed) or default
        mapping_config = index_config.get('mapping')
        if mapping_config:
            try:
                mapping = self._parse_mapping(mapping_config)
            except ValueError as e:
                logger.error(f"Index {index_name}: Invalid mapping configuration: {e}. Skipping index.")
                return 0
        else:
            mapping = self._get_default_about_mapping()
        
        about_file = self.config.get_about_file()
        
        if not about_file:
            logger.warning(f'"about_file" not set in configuration file, {index_name} will not be loaded!')
            return 0
        
        return self.load_about_page(index_name, mapping, about_file)
    
    def _process_model_index(self, index_config: Dict[str, Any]) -> int:
        """Process a model index.
        
        Args:
            index_config: Index configuration dictionary
            
        Returns:
            Number of documents loaded
        """
        index_name = index_config.get('index_name')
        subtype = index_config.get('subtype')
        
        if not self.model:
            logger.warning(f'"model_files" not set in configuration file, {index_name} will not be loaded!')
            return 0
        
        if not subtype:
            logger.warning(f'"subtype" not specified for model index {index_name}, will not be loaded!')
            return 0
        
        # Use provided mapping (parsed) or auto-generate based on subtype
        mapping_config = index_config.get('mapping')
        if mapping_config:
            try:
                mapping = self._parse_mapping(mapping_config)
            except ValueError as e:
                logger.error(f"Index {index_name}: Invalid mapping configuration: {e}. Skipping index.")
                return 0
        else:
            mapping = self._get_default_model_mapping(subtype)
        
        return self.load_model(index_name, mapping, subtype)
    
    
    def _process_query_index(self, index_config: Dict[str, Any]) -> int:
        """Process a query-based index (default behavior).
        
        Args:
            index_config: Index configuration dictionary
            
        Returns:
            Number of documents loaded from initial query
        """
        index_name = index_config.get('index_name')
        id_field = index_config.get('id_field')
        if not id_field:
            raise ValueError("id_field is required in index configuration")
        
        # REQUIRE mapping - skip index if missing
        mapping_config = index_config.get('mapping')
        if not mapping_config:
            if getattr(self, 'partition_mode', False):
                raise ValueError('Partitioned loading requires an explicit mapping')
            logger.error(f"Index {index_name} is missing required 'mapping' configuration. Skipping index.")
            return 0
        
        # Parse the mapping
        try:
            parsed_mapping = self._parse_mapping(mapping_config)
        except ValueError as e:
            if getattr(self, 'partition_mode', False):
                raise
            logger.error(f"Index {index_name}: Invalid mapping configuration: {e}. Skipping index.")
            return 0
        
        # Delete index if configured
        if self.config.get_clear_existing_indices():
            logger.info(f"Deleting index (if exists): {index_name}")
            self.opensearch.delete_index(index_name)
        
        # Create index with explicit mapping BEFORE processing any documents
        # This prevents OpenSearch from auto-creating the index with dynamic mapping
        # Use force=True to ensure we recreate the index even if it exists (in case it was auto-created)
        if self.config.get_allow_index_creation():
            logger.info(f"Creating index (if not exists): {index_name} with explicit mapping")
            self.opensearch.create_index(index_name, mapping=parsed_mapping, force=True,
                                         number_of_shards=index_config.get('number_of_shards', 2))
        
        # Execute initial query
        initial_query_config = index_config.get('initial_query')
        if not initial_query_config:
            raise ValueError(f"initial_query is required for index {index_name}")
        
        query = initial_query_config.get('query')
        if not query:
            raise ValueError(f"initial_query.query is required for index {index_name}")
        
        variables = initial_query_config.get('variables', {})
        page_size = initial_query_config.get('page_size', 10000)  # Default to 10000
        
        query_name = "Initial Query"
        logger.info(f"{index_name}:{query_name}: Starting initial query")
        
        # Track query execution time (will be set after generator is exhausted)
        query_key = f"{index_name}:{query_name}"
        
        total_documents = 0
        page_num = 0
        first_page_validated = False
        total_page_documents = []
        try:
            # Process pages incrementally
            # Note: Query execution time is tracked inside execute_paginated_query
            # and will be available in self.memgraph.last_query_time after the loop
            # Note: Initial queries always run completely (test_mode=False), even in test mode.
            # Only update queries are limited to one page in test mode.
            for page_documents in self.memgraph.execute_paginated_query(
                query, parameters=variables, page_size=page_size,
                index_name=index_name, query_name=query_name,
                test_mode=False
            ):
                page_num += 1
                
                if not page_documents:
                    continue
                
                # Validate fields on first page only
                if not first_page_validated:
                    if not self._validate_query_fields(index_name, page_documents, parsed_mapping):
                        # Validation failed - error already logged, skip entire index
                        raise ValueError(f"Index {index_name}: initial query returned unmapped fields")
                    first_page_validated = True
                total_page_documents.extend(page_documents)
                if self._documents_byte_size(total_page_documents) > OPENSEARCH_BATCH_BYTE_LIMIT:
                    total_documents, truncated_query = self._upsert_documents_with_retry(
                        index_name, query_name, page_num, total_page_documents,
                        id_field, query, total_documents
                    )
                    total_page_documents = []

            if total_page_documents:
                total_documents, truncated_query = self._upsert_documents_with_retry(
                    index_name, query_name, page_num, total_page_documents,
                    id_field, query, total_documents
                )
            
            if total_documents == 0:
                logger.warning(f"No documents returned from initial query for {index_name}")
                # Index was already created before processing pages, so no need to create again
            else:
                logger.info(f"{index_name}:{query_name}: Completed initial query: {total_documents} total documents processed")
        except ValueError as e:
            truncated_query = self._truncate_query(query)
            logger.error(f"Error executing initial query for {index_name}: {e}. Query: {truncated_query}. Skipping to next query.")
            raise
        finally:
            # Record query execution time (only Memgraph query time, not OpenSearch operations)
            # This is set after the generator is exhausted
            query_duration = self.memgraph.last_query_time
            if query_duration > 0:
                self.query_timings[query_key].append(query_duration)
        
        # Refresh index after all initial upsert operations complete
        self.opensearch.refresh_index(index_name)
        
        # Execute update queries
        update_queries = index_config.get('update_queries', [])
        for update_query_config in update_queries:
            try:
                self._process_update_query(index_name, id_field, update_query_config, parsed_mapping)
            except ValueError:
                if getattr(self, 'partition_mode', False):
                    raise
                # Validation failed in update query - skip entire index
                logger.error(f"Index {index_name}: Skipping remaining update queries due to validation failure.")
                break
        
        # Refresh index after all update queries complete
        if update_queries:
            self.opensearch.refresh_index(index_name)
        
        return total_documents

    def _upsert_documents_with_retry(self, index_name: str, query_name: str, page_num: int,
                                     documents: List[Dict[str, Any]], id_field: str, query: str,
                                     total_documents: int) -> int:
        """Upsert documents, retrying once on failure.

        Args:
            index_name: Name of the OpenSearch index
            query_name: Query name used in log messages
            page_num: Page number used in log messages
            documents: Documents to upsert
            id_field: Field name to use as document ID
            query: Cypher query, included in the error log if the retry fails
            total_documents: Running count of documents loaded so far

        Returns:
            Updated document count after a successful upsert

        Raises:
            Exception: If the retry also fails
        """
        truncated_query = None
        try:
            logger.info(f"{index_name}:{query_name}: Loading page {page_num} to OpenSearch: {len(documents)} documents")
            self.opensearch.bulk_upsert(index_name, documents, id_field, query_name=query_name)
            total_documents += len(documents)
            logger.info(f"{index_name}:{query_name}: Completed loading page {page_num} to OpenSearch: {len(documents)} documents (total: {total_documents})")
        except Exception as e:
            logger.warning(f"Error processing page {page_num} for {index_name}, retrying: {e}")
            try:
                logger.info(f"{index_name}:{query_name}: Retrying loading page {page_num} to OpenSearch: {len(documents)} documents")
                self.opensearch.bulk_upsert(index_name, documents, id_field, query_name=query_name)
                total_documents += len(documents)
                logger.info(f"{index_name}:{query_name}: Retry successful for page {page_num}: {len(documents)} documents (total: {total_documents})")
            except Exception as retry_error:
                truncated_query = self._truncate_query(query)
                logger.error(f"Retry failed for page {page_num} for {index_name}: {retry_error}. Query: {truncated_query}. Skipping entire index.")
                raise
        return total_documents, truncated_query

    def _update_documents_with_retry(self, index_name: str, query_name: str, page_num: int,
                                     updates: List[Dict[str, Any]], id_field: str, query: str,
                                     total_updates: int) -> int:
        """Update documents, retrying once on failure.

        Args:
            index_name: Name of the OpenSearch index
            query_name: Query name used in log messages
            page_num: Page number used in log messages
            updates: Documents to update
            id_field: Field name to use as document ID
            query: Cypher query, included in the error log if the retry fails
            total_updates: Running count of updates loaded so far

        Returns:
            Updated count after a successful update

        Raises:
            Exception: If the retry also fails
        """
        truncated_query = None
        try:
            if query_name:
                logger.info(f"{index_name}:{query_name}: Loading page {page_num} to OpenSearch: {len(updates)} updates")
            else:
                logger.info(f"{index_name}: Loading page {page_num} to OpenSearch: {len(updates)} updates")
            self.opensearch.bulk_update(index_name, updates, id_field, query_name=query_name)
            total_updates += len(updates)
            if query_name:
                logger.info(f"{index_name}:{query_name}: Completed loading page {page_num} to OpenSearch: {len(updates)} updates (total: {total_updates})")
            else:
                logger.info(f"{index_name}: Completed loading page {page_num} to OpenSearch: {len(updates)} updates (total: {total_updates})")
        except Exception as e:
            query_display = query_name if query_name else 'unnamed'
            logger.warning(f"Error processing page {page_num} for update query '{query_display}' in {index_name}, retrying: {e}")
            try:
                if query_name:
                    logger.info(f"{index_name}:{query_name}: Retrying loading page {page_num} to OpenSearch: {len(updates)} updates")
                else:
                    logger.info(f"{index_name}: Retrying loading page {page_num} to OpenSearch: {len(updates)} updates")
                self.opensearch.bulk_update(index_name, updates, id_field, query_name=query_name)
                total_updates += len(updates)
                if query_name:
                    logger.info(f"{index_name}:{query_name}: Retry successful for page {page_num}: {len(updates)} updates (total: {total_updates})")
                else:
                    logger.info(f"{index_name}: Retry successful for page {page_num}: {len(updates)} updates (total: {total_updates})")
            except Exception as retry_error:
                query_display = query_name if query_name else 'unnamed'
                truncated_query = self._truncate_query(query)
                logger.error(f"Retry failed for page {page_num} for update query '{query_display}' in {index_name}: {retry_error}. Query: {truncated_query}. Skipping entire index.")
                raise
        return total_updates, truncated_query

    def _documents_byte_size(self, documents: List[Dict[str, Any]]) -> int:
        """Return the UTF-8 JSON size of a document list in bytes."""
        if not documents:
            return 0
        return len(json.dumps(documents, default=str).encode("utf-8"))
    
    def load_about_page(self, index_name: str, mapping: Dict[str, Any], file_name: str) -> int:
        """Load about page content from YAML file.
        
        Args:
            index_name: Name of the index
            mapping: Index mapping configuration
            file_name: Path to about file YAML
            
        Returns:
            Number of pages loaded
        """
        logger.info('Indexing content from about page')
        if not os.path.isfile(file_name):
            raise ValueError(f'"{file_name}" is not a file!')
        
        # Delete and recreate index with mapping
        if self.config.get_clear_existing_indices():
            logger.info(f"Deleting index (if exists): {index_name}")
            self.opensearch.delete_index(index_name)
        
        if self.config.get_allow_index_creation():
            logger.info(f"Creating index (if not exists): {index_name}")
            self.opensearch.create_index(index_name, mapping=mapping)
        
        # Load and index pages
        page_count = 0
        parallel_pages = []
        with open(file_name) as file_obj:
            about_file = yaml.safe_load(file_obj)
            if not about_file:
                logger.warning(f"About file {file_name} is empty")
                return 0
            
            for page in about_file:
                page_num = page.get('page')
                if page_num is None:
                    logger.warning(f"Skipping page without 'page' field: {page}")
                    continue
                
                logger.info(f'Indexing about page "{page_num}"')
                doc_id = f'page{page_num}'
                if getattr(self, 'partition_mode', False):
                    parallel_pages.append((doc_id, page))
                else:
                    self.opensearch.upsert_document(index_name, doc_id, page)
                page_count += 1
        
        if parallel_pages:
            self.opensearch.upsert_pages(index_name, parallel_pages)

        # Refresh index
        self.opensearch.refresh_index(index_name)
        
        return page_count
    
    def read_model(self, model_files: List[str]):
        """Read and initialize model from files.
        
        Args:
            model_files: List of model YAML file paths
        """
        from .schema import Schema
        from .props import Props
        
        # Validate model files exist
        for file_name in model_files:
            if not os.path.isfile(file_name):
                raise ValueError(f'"{file_name}" is not a file!')
        
        # Initialize model with default type mapping
        props = Props()
        self.model = Schema(model_files, props)
        logger.info("Model loaded successfully")
    
    def get_model_data(self, subtype: str):
        """Generate model data documents for indexing.
        
        Args:
            subtype: Type of model data ('node', 'property', or 'value')
            
        Yields:
            Dictionary documents for indexing
        """
        from .schema import PROPERTIES, PROP_TYPE, DESCRIPTION, REQUIRED, ENUM, PROP_ENUM
        
        if not self.model:
            return
        
        nodes = self.model.nodes
        for node_name, obj in nodes.items():
            # Safely get properties, defaulting to empty dict if PROPERTIES key doesn't exist
            props = obj.get(PROPERTIES, {})
            
            if subtype == 'node':
                yield {
                    'id': node_name,
                    'type': 'node',
                    'node': node_name,
                    'node_name': node_name,
                    'node_kw': node_name
                }
            else:
                for prop_name, prop in props.items():
                    # Skip relationship based properties
                    if "@relation" in prop.get(PROP_TYPE, ''):
                        continue
                    
                    if subtype == 'property':
                        yield {
                            'id': f"{node_name}_{prop_name}",
                            'type': 'property',
                            'node': node_name,
                            'node_name': node_name,
                            'property': prop_name,
                            'property_name': prop_name,
                            'property_kw': prop_name,
                            'property_description': prop.get(DESCRIPTION, ''),
                            'property_required': prop.get(REQUIRED, False),
                            'property_type': PROP_ENUM if ENUM in prop else prop.get(PROP_TYPE, 'String')
                        }
                    elif subtype == 'value' and ENUM in prop:
                        for value in prop[ENUM]:
                            yield {
                                'id': f"{node_name}_{prop_name}_{value}",
                                'type': 'value',
                                'node': node_name,
                                'node_name': node_name,
                                'property': prop_name,
                                'property_name': prop_name,
                                'property_description': prop.get(DESCRIPTION, ''),
                                'property_required': prop.get(REQUIRED, False),
                                'property_type': PROP_ENUM,
                                'value': value,
                                'value_kw': value
                            }
    
    def load_model(self, index_name: str, mapping: Dict[str, Any], subtype: str) -> int:
        """Load model data into index.
        
        Args:
            index_name: Name of the index
            mapping: Index mapping configuration
            subtype: Type of model data ('node', 'property', or 'value')
            
        Returns:
            Number of documents loaded
        """
        logger.info(f'Indexing data model (subtype: {subtype})')
        if not self.model:
            logger.warning(f'Data model is not loaded, {index_name} will not be loaded!')
            return 0
        
        # Delete and recreate index with mapping
        if self.config.get_clear_existing_indices():
            logger.info(f"Deleting index (if exists): {index_name}")
            self.opensearch.delete_index(index_name)
        
        if self.config.get_allow_index_creation():
            logger.info(f"Creating index (if not exists): {index_name}")
            self.opensearch.create_index(index_name, mapping=mapping)
        
        # Collect all documents for bulk loading
        documents = list(self.get_model_data(subtype))
        
        if documents:
            logger.info(f"Loading {len(documents)} model documents into {index_name}")
            self.opensearch.bulk_upsert(index_name, documents, id_field='id', query_name=f"Model-{subtype}")
            logger.info(f"Completed loading model data into {index_name}")
        else:
            logger.warning(f"No model data generated for subtype {subtype}")
        
        # Refresh index
        self.opensearch.refresh_index(index_name)
        
        return len(documents)
    
    def _process_update_query(self, index_name: str, id_field: str,
                             update_query_config: Dict[str, Any], mapping: Dict[str, Dict[str, Any]]):
        """Process an update query.
        
        Args:
            index_name: Name of the OpenSearch index
            id_field: Field name to use as document ID
            update_query_config: Update query configuration
            mapping: Parsed mapping dictionary for field validation
        """
        query_name = update_query_config.get('name')
        query = update_query_config.get('query')
        if not query:
            query_display = query_name if query_name else 'unnamed'
            logger.warning(f"Update query '{query_display}' missing query, skipping")
            return
        
        # Warn if query name is missing
        if not query_name:
            logger.warning(f"{index_name}: Update query missing name, proceeding without query name prefix")
            query_name = "unnamed"
        
        variables = update_query_config.get('variables', {})
        page_size = update_query_config.get('page_size', 10000)  # Default to 10000
        
        if query_name:
            logger.info(f"{index_name}:{query_name}: Starting update query")
        else:
            logger.info(f"{index_name}: Starting update query")
        
        # Track query execution time (will be set after generator is exhausted)
        query_key = f"{index_name}:{query_name}"
        
        total_updates = 0
        page_num = 0
        first_page_validated = False
        
        # Get test_mode setting
        test_mode = self.config.get_test_mode()
        total_update_pages = []
        
        try:
            # Process pages incrementally
            # Note: Query execution time is tracked inside execute_paginated_query
            # and will be available in self.memgraph.last_query_time after the loop
            for page_updates in self.memgraph.execute_paginated_query(
                query, parameters=variables, page_size=page_size,
                index_name=index_name, query_name=query_name,
                test_mode=test_mode
            ):
                page_num += 1
                
                if not page_updates:
                    continue
                
                # Validate fields on first page
                if not first_page_validated:
                    if not self._validate_query_fields(index_name, page_updates, mapping):
                        # Validation failed - error already logged, raise to skip entire index
                        raise ValueError(f"Update query '{query_name}' returned unmapped fields. Skipping entire index.")
                    first_page_validated = True
                total_update_pages.extend(page_updates)
                # if the total size of the documents is greater than the UPDATE_BATCH_BYTE_LIMIT, update the documents in a batch
                if self._documents_byte_size(total_update_pages) > OPENSEARCH_BATCH_BYTE_LIMIT:
                    total_updates, _ = self._update_documents_with_retry(
                        index_name, query_name, page_num, total_update_pages,
                        id_field, query, total_updates
                    )
                    total_update_pages = []

            if total_update_pages:
                total_updates, _ = self._update_documents_with_retry(
                    index_name, query_name, page_num, total_update_pages,
                    id_field, query, total_updates
                )
            
            if total_updates == 0:
                if query_name:
                    logger.info(f"{index_name}:{query_name}: No updates returned from query")
                else:
                    logger.info(f"{index_name}: No updates returned from query")
            else:
                if query_name:
                    logger.info(f"{index_name}:{query_name}: Completed update query: {total_updates} total updates processed")
                else:
                    logger.info(f"{index_name}: Completed update query: {total_updates} total updates processed")
        except ValueError as e:
            query_display = query_name if query_name else 'unnamed'
            truncated_query = self._truncate_query(query)
            logger.error(f"Index {index_name}: Update query '{query_display}' failed: {e}. Query: {truncated_query}. Skipping entire index.")
            raise
        finally:
            # Record query execution time (only Memgraph query time, not OpenSearch operations)
            # This is set after the generator is exhausted
            query_duration = self.memgraph.last_query_time
            if query_duration > 0:
                self.query_timings[query_key].append(query_duration)
    
    def _print_summary(self, total_time: float):
        """Print and save loading summary.
        
        Args:
            total_time: Total execution time in seconds
        """
        # Create logs directory if it doesn't exist
        logs_dir = Path("logs")
        logs_dir.mkdir(exist_ok=True)
        
        # Generate filename with timestamp
        timestamp = datetime.now().strftime("%Y%m%d-%H:%M")
        summary_filename = logs_dir / f"{timestamp}.loading-summary"
        
        # Build summary text
        lines = []
        lines.append("=" * 80)
        lines.append("Index Loading Summary")
        lines.append("=" * 80)
        lines.append("")
        lines.append(f"{'Index Name':<40} {'Documents':<15} {'Time':<15}")
        lines.append("-" * 80)
        
        for stat in self.index_stats:
            index_name = stat['index_name']
            doc_count = stat['document_count']
            duration = stat['duration']
            error = stat['error']
            
            # Format document count
            if error:
                doc_str = "ERROR"
            else:
                doc_str = str(doc_count)
            
            # Format time
            time_str = self._format_time(duration)
            
            lines.append(f"{index_name:<40} {doc_str:<15} {time_str:<15}")
        
        lines.append("-" * 80)
        lines.append(f"{'Total':<40} {'':<15} {self._format_time(total_time):<15}")
        failed_count = sum(bool(stat['error']) for stat in self.index_stats)
        lines.append(f"Succeeded: {len(self.index_stats) - failed_count}  Failed: {failed_count}")
        if failed_count:
            lines.append('INCOMPLETE: elapsed time includes failed index loads.')
        lines.append("=" * 80)
        
        summary_text = "\n".join(lines)
        
        # Print to console
        logger.info("\n" + summary_text)
        
        # Save to file
        try:
            with open(summary_filename, 'w') as f:
                f.write(summary_text)
            logger.info(f"Summary saved to {summary_filename}")
        except Exception as e:
            logger.error(f"Failed to save summary to file: {e}")
    
    def _save_query_timings(self):
        """Save query execution timing data to file."""
        if not self.query_timings:
            return
        
        # Create logs directory if it doesn't exist
        logs_dir = Path("logs")
        logs_dir.mkdir(exist_ok=True)
        
        # Generate filename with timestamp
        timestamp = datetime.now().strftime("%Y%m%d-%H:%M")
        timing_filename = logs_dir / f"{timestamp}.query-timing"
        
        # Build timing text
        lines = []
        lines.append("Query Execution Times (Average)")
        lines.append("=" * 80)
        lines.append("")
        lines.append(f"{'Query':<60} {'Avg Time (s)':<20}")
        lines.append("-" * 80)
        
        # Sort by query key for consistent output
        for query_key in sorted(self.query_timings.keys()):
            timings = self.query_timings[query_key]
            if timings:
                avg_time = sum(timings) / len(timings)
                lines.append(f"{query_key:<60} {avg_time:.4f}")
        
        lines.append("=" * 80)
        
        timing_text = "\n".join(lines)
        
        # Save to file (do not print to console)
        try:
            with open(timing_filename, 'w') as f:
                f.write(timing_text)
            logger.debug(f"Query timings saved to {timing_filename}")
        except Exception as e:
            logger.error(f"Failed to save query timings to file: {e}")


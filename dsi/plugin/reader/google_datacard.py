from collections import OrderedDict
from pandas import DataFrame

from dsi.plugin.reader.yaml import YAML

class Google_Datacard(YAML):
    """
    DSI Reader that stores a dataset's data card as a row in the `google_datacard` table.
    Input datacard should follow template in `examples/test/template_dc_google.yml`
    """
    def __init__(self, filenames, **kwargs):
        """
        `filenames` : str, list of str, or data object (dict or pandas DataFrame)
            File name(s) of YAML data card files to ingest. 
            Each file must adhere to the Google Data Cards Playbook metadata standard.
        """
        super().__init__(filenames, **kwargs)
        if isinstance(filenames, str):
            self.datacard_files = [filenames]
        else:
            self.datacard_files = filenames
        self.datacard_data = OrderedDict()

    def add_rows(self) -> None:
        """
        Flattens data in the input data card as a row in the `google_datacard` table
        """
        expected_columns = ['dataset_name', 'summary', 'dataset_link', 'documentation_link', 'datacard_author1', 'datacard_author2', 
                            'datacard_author3', 'publishing_organization', 'publishing_POC', 'publishing_POC_affiliation', 
                            'publishing_POC_contact', 'dataset_owner1', 'dataset_owner2', 'dataset_owner3', 'dataset_owners_affiliation', 
                            'dataset_owners_contact', 'funding_institution', 'funding_summary', 'data_subjects', 'data_sensitivity', 
                            'version', 'maintenance_status', 'last_updated', 'release_date', 'motivation', 'dataset_uses', 
                            'citation_guidelines', 'citation_bibtex', 'collection_methods_used', 'source', 'platform', 
                            'dates_of_collection', 'type_of_data', 'data_selection', 'data_inclusion', 'data_exclusion']
        if isinstance(self.datacard_files, dict):
            self.set_schema(OrderedDict([("google_datacard", self.store_dict("Google", self.datacard_files, expected_columns))]))
        elif isinstance(self.datacard_files, DataFrame):
            self.set_schema(OrderedDict([("google_datacard", self.store_dataframe("Google", self.datacard_files, expected_columns))]))
        elif isinstance(self.datacard_files, list):

            temp_data = OrderedDict()

            for filename in self.datacard_files:
                with open(filename, 'r') as yaml_file:
                    data = self._safe_load(yaml_file)
                
                section_headers = ["summary", "authorship", "overview", "provenance", "sampling_methods", "known_applications_and_benchmarks"]
                if not set(data.keys()).issubset(section_headers):
                    raise KeyError(f"Error in reading {filename} data card. Please ensure section names match the ones in the Google template")
                
                field_names = []
                sampling_fields = []
                ml_fields = []
                for element, val in data.items():
                    for inner_key, inner_val in val.items():
                        if inner_key not in temp_data.keys():
                            temp_data[inner_key] = [inner_val]
                        else:
                            temp_data[inner_key].append(inner_val)
                            
                        if element == "sampling_methods":
                            sampling_fields.append(inner_key)
                        elif element == "known_applications_and_benchmarks":
                            ml_fields.append(inner_key)
                        else:
                            field_names.append(inner_key)

                if not set(field_names).issubset(expected_columns):
                    raise ValueError(f"Error in reading {filename} data card. Ensure all fields match the Google dc template")
                
                if not set(sampling_fields).issubset(['sampling_method_used', 'sampling_criteria1', 'sampling_criteria2', 'sampling_criteria3']):
                    raise KeyError(f"Error in reading {filename} data card. Ensure all fields in 'sampling_methods' match the Google dc template")
                
                if not set(ml_fields).issubset(['ml_applications', 'ml_model_name', 'evaluation_accuracy', 'evaluation_precision', 
                                                    'evaluation_recall', 'evaluation_performance_metric']):
                    raise KeyError(f"Error reading {filename}. Ensure all fields in 'known_applications_and_benchmarks' match the Google dc template")
            self.datacard_data["google_datacard"] = temp_data
            self.set_schema(self.datacard_data)
        else:
            raise TypeError("Input for the GoogleDatacard reader must be an YAML file, dictionary or pandas DataFrame")
[DefaultOutputDestinationSettings = [DestinationDefinition = [Kind = "Reference", QueryName = "DefaultDestination", IsNewTarget = true], UpdateMethod = [Kind = "Replace"], DestinationTypeSettings = [Kind = "Table"]], StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[BindToDefaultDestination = true]
shared stores_dataflow = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "9071b9bf-6f14-4c10-8df1-a3b266eee0a7"]}[Data],
  #"Navigation 1" = Navigation{[lakehouseId = "d9b903ee-a666-46c4-8437-267e8ac12725"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "bronze.stores", ItemKind = "Table"]}[Data],
  #"Removed columns" = Table.RemoveColumns(#"Navigation 2", {"_ingested_at", "_source_file"}),
  #"Renamed columns" = Table.RenameColumns(#"Removed columns", {{"Store", "store_id"}, {"Type", "store_type"}, {"Size", "store_size"}}),
  #"Filtered rows" = Table.SelectRows(#"Renamed columns", each [store_size] > 0),
  #"Inserted conditional column" = Table.AddColumn(#"Filtered rows", " size_category", each if [store_size] > 150000 then "Large" else if [store_size] >= 75000 then "Medium " else "Small"),
  #"Changed column type" = Table.TransformColumnTypes(#"Inserted conditional column", {{" size_category", type text}}),
  #"Renamed columns 1" = Table.RenameColumns(#"Changed column type", {{" size_category", "size_category"}})
in
  #"Renamed columns 1";
shared DefaultDestination = let
  Source = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false, HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true]),
  #"Navigation 1" = Source{[workspaceId = "9071b9bf-6f14-4c10-8df1-a3b266eee0a7"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[lakehouseId = "d9b903ee-a666-46c4-8437-267e8ac12725"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Id = "practice", ItemKind = "Schema"]}[Data]
in
  #"Navigation 3";

# pipeline-map.json fields

```text
tool, version          "adf-pipeline-mapper" and the mapper's version
summary                factory, input git|arm, counts of pipelines, activities (and activity_types{}), datasets,
                       linked_services, dataflows, triggers, global_parameters, execute_pipeline_calls,
                       lineage_entries, objects, errors, warnings, infos
sources[]              kind git|arm, file: what was read
factory                name, file, global_parameters{name} {type, value, used_by[]}
hierarchy[]            one tree per pipeline that a trigger starts or nothing else calls
  pipeline, via        pipeline name and the Execute Pipeline activity that runs it (null at the top)
  triggers[]           triggers that start this pipeline
  children[]           pipelines it runs, same shape
  missing / cycle / truncated   set when a target is not found, a call loops back, or depth passes 25
pipelines{name}
  file, description, folder, concurrency, annotations[]
  parameters{name}     type, default, has_default, required (no default), used_in[] ("Activity (where)")
  variables{name}      type, default
  top_level[]          paths of the activities on the pipeline canvas
  activities[]         every activity, nested ones included, in file order
    name, type, path   path is Container/Child for nested activities
    container, branch  enclosing activity path; loop, true, false, case:<value> or default
    depth, description, state Active|Inactive
    depends_on[]       activity, conditions[] (Succeeded, Failed, Completed, Skipped)
    policy             timeout, retry, retry_interval_seconds, secure_input, secure_output
    linked_service     for activities that name one (stored procedure, Script, ...)
    inputs[], outputs[], dataset   dataset references: dataset, parameters[] {name, value, from}
    children{branch}   for ForEach, Until, IfCondition, Switch: activity paths per branch
    refs               parameters[], global_parameters[], variables[], activities[], dataset_parameters[],
                       linked_service_parameters[], system[], trigger[], item (true when item() is used)
    type-specific      Copy: source {type, query, procedure}, sink {type, write_behavior, pre_copy_script,
                       procedure, table_option}, staging; Lookup: source, first_row_only;
                       ExecutePipeline: pipeline, wait_on_completion, parameters[];
                       ExecuteDataFlow: dataflow, dataflow_parameters[], dataset_parameters{stream}[], compute;
                       stored procedure: procedure, procedure_parameters[]; Script: scripts[] {type, text};
                       SetVariable/AppendVariable: variable, value; ForEach: items, is_sequential, batch_count;
                       Until/IfCondition/Switch: expression (and cases[] for Switch); Filter: items, condition;
                       Web: method, url; Wait: wait_seconds; notebooks: notebook
  called_by[]          {pipeline, activity}; triggered_by[]; calls[]
triggers{name}         file, type, runtime_state, description, schedule{}, pipelines[] {pipeline, parameters[]}
datasets{name}         file, type, folder, linked_service, linked_service_parameters{}, parameters{},
                       location_type, fields{} (schema, table, folderPath, fileName, relativeUrl, ... as written)
linked_services{name}  file, type, description, connect_via, parameters{}, authentication,
                       secrets[] {property, kind inline|key_vault|arm_parameter, secret_name, store},
                       type_properties (with every secret replaced by ***)
dataflows{name}        file, type, folder, sources[] / sinks[] {name, dataset, linked_service, inline},
                       transformations[], script_lines
integration_runtimes{} file, type, description
parameter_flow[]       one entry per trigger-to-pipeline and Execute Pipeline call
  from                 {kind trigger, name} or {kind pipeline, name, activity}
  to, found            target pipeline and whether it exists
  parameters[]         parameter, value, from {kind ...}, declared, lands_in[]; a declared parameter that
                       is not passed appears with from.kind default (and its value) or missing
lineage[]              pipeline, activity, type, sources[], sinks[]
  endpoint             dataset, linked_service, store (linked service type), kind table|file|api|procedure|
                       collection, object (with {placeholders} for run-time values), resolved, via
                       query|procedure|script|delete, stream (data flows)
objects{"ls:object"}   object, kind, linked_service, store, resolved, read_by[], written_by[]
issues[]               severity error|warning|info, code, message, and where: pipeline, activity, trigger,
                       dataset, linked_service, dataflow, file
```

## Issue codes

| Code | Severity | Meaning |
|---|---|---|
| `missing-pipeline`, `missing-dataset`, `missing-dataflow`, `missing-linked-service` | error | a reference to something that was not found |
| `missing-parameter` | error | a trigger, Execute Pipeline or dataset reference leaves out a required parameter |
| `unknown-parameter` | warning | a parameter is passed that the target does not declare (with a hint for near misses) |
| `undeclared-parameter`, `undeclared-global-parameter`, `undeclared-variable`, `undeclared-dataset-parameter` | error | an expression uses a name that is not declared |
| `missing-dependency` | error | `dependsOn` names an activity that does not exist, or is in another container |
| `dependency-cycle`, `pipeline-cycle` | error | activities, or Execute Pipeline calls, loop back on themselves |
| `duplicate-activity`, `bad-condition` | error | an activity name is used twice in a pipeline, or a dependency condition is not one ADF knows |
| `missing-activity-reference` | error | `activity('X')` names an activity that does not exist |
| `activity-not-upstream` | warning | an activity reads another's output without running after it |
| `item-outside-loop` | error | `item()` used outside a ForEach |
| `variable-in-parallel-loop` | warning | Set Variable inside a parallel ForEach, so iterations overwrite each other |
| `no-wait-before-dependents` | warning | Execute Pipeline does not wait, but later activities run on its success |
| `missing-integration-runtime` | warning | a linked service runs on an integration runtime that was not found |
| `never-runs`, `trigger-stopped`, `inactive-activity` | info | nothing starts it, the trigger is stopped, or the activity is deactivated |
| `unused-parameter`, `unused-global-parameter`, `unused-dataset`, `unused-linked-service` | info | declared but not used |
| `bad-file`, `duplicate-name`, `input-missing` | error/warning | a file could not be read, a name is defined twice, or a path does not exist |

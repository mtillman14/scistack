#!/bin/bash
# Stage 0 inventory for .claude/plan-plot-studio-data-pane-cleanup.md. Run: bash .claude/plan-plot-layers-inventory.sh
S=${TMPDIR:-/tmp}/plot-layers-inventory; mkdir -p $S
cd "$(git rev-parse --show-toplevel)"
ROOTS="scistackplot scistackplotdb scistack-gui/scistack_gui scistack-gui/frontend/src scistack-gui/extension/src scistack-gui/tests scistackstats scistackstatsdb scimatlab"
declare -A P
P[A_measures]='\by_measure\b|measures\[0\]|\.measures\b|"measures"|\bmeasures='
P[B_variant_sets]='variant_sets|VariantSet\b|variantSets|variant_set\(|defined_sets|set_name\('
P[C_x_measure]='x_measure|xMeasure'
P[D_custom_inputs]='custom\.inputs|custom\?\.inputs|\.custom\.inputs|"inputs":|data_params'
P[E_references]='spec\.references|\.references\b|"references"|ReferenceLine|attach_references|reference_marks|addReference|join_reference'
P[F_variant_factor]='VARIANT_FACTOR|"Variant"|PANEL_FACTOR'
P[G_style_layer]='line_weight|sample_weight|marker_size|mark_color|style\.alpha|"alpha"'
P[H_kind_opts]='\.histogram\b|\.regression\b|\.kde\b|\.categorical\b|spec\.bar\b|cell_statistic|index_column|HistogramOptions|RegressionOptions|KdeOptions|CategoricalOptions|BarOptions'
P[I_stats_layer]='\.aggregate\b|show_sample|join_sample|sample_color|sample_in_legend|\.comparison\b'
P[J_kind]='spec\.kind\b|PlotKind\b|\.kind ===|setKind'
P[K_saved_scope]='list_saved_plots|save_plot\(|scope_column|SavedPlot'
P[L_pins]='variant_selection|default_pin|CodeIsLatest|latest_column|follow_latest|\.frozen\b|"frozen"|frozen:|_apply_default_pin|effective_selection'
P[M_describe_variable]='plot_describe|stackable_with|stackable_report|joinable_with|openedVariable|stackable_refused'
P[N_custom_fn]='custom\.function|CustomPlot\b|custom\.options|as_table'
for k in $(echo "${!P[@]}" | tr ' ' '\n' | sort); do
  grep -rEc --include=*.py --include=*.ts --include=*.tsx --include=*.m "${P[$k]}" $ROOTS 2>/dev/null | grep -v ":0$" | grep -v "/generated/\|/static/\|__pycache__\|node_modules" | sort -t: -k2 -nr > $S/inv_$k.txt
  grep -v "/tests/\|\.test\.ts" $S/inv_$k.txt > $S/src_$k.txt; grep "/tests/\|\.test\.ts" $S/inv_$k.txt > $S/test_$k.txt
  printf "%-20s src files=%4s hits=%5s | test files=%4s hits=%5s\n" $k $(wc -l < $S/src_$k.txt) $(awk -F: '{s+=$2} END{print s+0}' $S/src_$k.txt) $(wc -l < $S/test_$k.txt) $(awk -F: '{s+=$2} END{print s+0}' $S/test_$k.txt)
done
cat $S/src_*.txt | cut -d: -f1 | sort -u > $S/all_src_files.txt; cat $S/test_*.txt | cut -d: -f1 | sort -u > $S/all_test_files.txt
wc -l $S/all_src_files.txt $S/all_test_files.txt

while read f; do
  tags=""; total=0
  for t in $S/src_*.txt; do k=$(basename $t .txt | sed 's/src_//'); c=$(grep -F "$f:" $t | head -1 | awk -F: '{print $NF}'); if [ -n "$c" ]; then tags="$tags ${k%%_*}$c"; total=$((total+c)); fi; done
  echo "$f|$total|$tags"
done < $S/all_src_files.txt

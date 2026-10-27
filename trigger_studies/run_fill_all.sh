#!/bin/bash
# Fill trigger-efficiency histograms for every sample the SF derivation uses, both years.
# Run inside the analysis container from the repo root, e.g.
#   singularity exec --bind "$(readlink $HOME)" --bind /uscms_data --bind /cvmfs \
#     --bind /etc/grid-security/certificates \
#     /cvmfs/unpacked.cern.ch/gitlab-registry.cern.ch/mrogulji/run3-xhbb-anomaly:master/ \
#     bash trigger_studies/run_fill_all.sh
# (the same image anomaly_exec uses; anomaly_exec itself only wraps python3).
# NJOBS datasets run in parallel, each with 4 threads.
set -u
cd "$(dirname "$0")/.."
NJOBS=${NJOBS:-4}
YEARS=${YEARS:-"2024 2025"}

MC="QCD-4Jets_HT-400to600 QCD-4Jets_HT-600to800 QCD-4Jets_HT-800to1000 QCD-4Jets_HT-1000to1200
QCD-4Jets_HT-1200to1500 QCD-4Jets_HT-1500to2000 QCD-4Jets_HT-2000 TTto4Q TTtoLNu2Q
Zto2Q-2Jets_HT-200 Zto2Q-2Jets_HT-400 Zto2Q-2Jets_HT-600
MX2000_MY200 MX3000_MY300 MX1800_MY100 MX2500_MY400 MX3500_MY200"

jobs_list=()
for year in $YEARS; do
    host=cmseos.fnal.gov
    muon=$(xrdfs $host ls /store/group/lpchbbrun3/$USER/run3-xhbb-anomaly/20260904/$year/skims \
           | xargs -n1 basename | grep '^Muon')
    for ds in $muon $MC; do jobs_list+=("$year $ds"); done
done

mkdir -p trigger_studies/hists/logs
printf '%s\n' "${jobs_list[@]}" | xargs -P "$NJOBS" -L 1 bash -c '
    year=$0; ds=$1
    out=trigger_studies/hists/$year/trig_$ds.root
    if [ -s "$out" ]; then echo "skip $year $ds"; exit 0; fi
    python3 trigger_studies/fill_trigger_histograms.py --year $year --dataset $ds \
        > trigger_studies/hists/logs/${year}_$ds.log 2>&1 && echo "done $year $ds" || echo "FAILED $year $ds"
'

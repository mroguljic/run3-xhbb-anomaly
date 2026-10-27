#include "ROOT/RVec.hxx"
#include <cmath>
#include <cstdlib>

using namespace ROOT::VecOps; //RVec

//True if a b and an anti-b from the same H (pdgId 25) or Y (pdgId 35, as in our XtoYH samples)
//decay both lie within dRmax of the jet, i.e. the jet is a genuine X->bb jet of the kind the
//Z->bb Xbb calibration describes. Reads the lund_gen_* hard-process chain from the stage-1 skim,
//where mothIdx points into the full GenPart collection, so two quarks share a parent iff their
//mothIdx are equal.
bool IsGenBBJet(
    float jetEta,
    float jetPhi,
    const RVec<float> &genEta,
    const RVec<float> &genPhi,
    const RVec<int> &genPdgId,
    const RVec<int> &genMothIdx,
    const RVec<int> &genMothPdgId,
    float dRmax)
{
    for (size_t i = 0; i < genPdgId.size(); ++i) {
        if (genPdgId[i] != 5) continue;
        if (genMothPdgId[i] != 25 && genMothPdgId[i] != 35) continue;
        if (DeltaR(jetEta, genEta[i], jetPhi, genPhi[i]) > dRmax) continue;
        for (size_t j = 0; j < genPdgId.size(); ++j) {
            if (genPdgId[j] != -5 || genMothIdx[j] != genMothIdx[i]) continue;
            if (DeltaR(jetEta, genEta[j], jetPhi, genPhi[j]) <= dRmax) return true;
        }
    }
    return false;
}

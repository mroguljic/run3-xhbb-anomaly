// H-candidate Xbb efficiency SF (corrections/xbb_sf/xbb_sf_<year>.json, see corrections/make_xbb_sf.py).
// Returns {nominal, up, down}. Jets that are not genuine X->bb (IsGenBBJet) get weight 1 with no uncertainty.

#include <correction.h>
#include <ROOT/RVec.hxx>

using ROOT::VecOps::RVec;

class XbbSF_weight {
    private:
        std::unique_ptr<correction::CorrectionSet> _cset;
        std::string _key;
    public:
        XbbSF_weight(std::string fname, std::string key);
        ~XbbSF_weight(){};
        RVec<float> eval(float h_pt, float h_xbb, bool h_is_gen_bb);
};

XbbSF_weight::XbbSF_weight(std::string fname, std::string key) : _key(key) {
    _cset = correction::CorrectionSet::from_file(fname.c_str());
};

RVec<float> XbbSF_weight::eval(float h_pt, float h_xbb, bool h_is_gen_bb) {
    RVec<float> out {1.0, 1.0, 1.0};
    if (!h_is_gen_bb) return out;

    correction::Correction::Ref ref = _cset->at(_key);
    RVec<std::string> systematics {"nominal", "up", "down"};
    for (int i = 0; i < 3; i++) {
        out[i] = ref->evaluate({systematics.at(i), h_pt, h_xbb});
    }
    return out;
};

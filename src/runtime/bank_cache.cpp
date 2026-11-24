#include "hbf_eventlab/runtime/bank_cache.hpp"
#include "hbf_eventlab/interfaces/model_data.hpp"
namespace hbf_eventlab {
namespace {
bool same_page(PhysicalNandAddress a,PhysicalNandAddress b) {
    return block_of(a)==block_of(b) && a.page==b.page;
}
}
BankCache::~BankCache() {
    // Device events have been cancelled and all model leases destroyed.
    for (auto& bank:banks_) for (std::uint32_t i=0;i<bank.second.size();++i) {
        auto& s=bank.second[i];
        if (s.physical_owner) data_port_->cache_retired({bank.first,i,s.generation});
    }
}
void BankCache::retire_if_unused(CacheFill fill,Slot& s) noexcept {
    if (s.physical_owner && !s.tag && !s.filling && !s.references) {
        s.physical_owner=false;
        data_port_->cache_retired(fill);
    }
}
void BankCache::invalidate_slot(CacheFill fill,Slot& s) noexcept {
    s.tag.reset();
    s.fill_valid=false;
    retire_if_unused(fill,s);
}
bool BankCache::contains(PhysicalNandAddress a) const {
    const auto it=banks_.find(bank_of(a)); if(it==banks_.end()) return false;
    for(const auto& s:it->second) if(!s.filling && s.tag && same_page(*s.tag,a)) return true;
    return false;
}
bool BankCache::can_fill(BankKey b) const {
    const auto it=banks_.find(b); if(it==banks_.end()) return true;
    for(const auto& s:it->second) if(!s.filling && !s.references) return true;
    return false;
}
std::optional<CacheFill> BankCache::begin_fill(PhysicalNandAddress a,const PageData* page) {
    auto& slots=banks_[bank_of(a)]; std::optional<std::uint32_t> victim;
    for(std::uint32_t i=0;i<2;++i) {
        const auto& s=slots[i]; if(s.filling || s.references) continue;
        if(!victim || (!s.tag && slots[*victim].tag) ||
           (s.tag.has_value()==slots[*victim].tag.has_value() && s.age<slots[*victim].age)) victim=i;
    }
    if(!victim) return {};
    auto& s=slots[*victim];
    invalidate_slot({bank_of(a),*victim,s.generation},s);
    s.generation=Generation{checked_add(s.generation.value,1)};
    s.tag=a; s.tag->byte_offset=0; s.filling=true; ++filling_; s.fill_valid=page!=nullptr;
    if(page) s.data=*page;
    s.age=checked_add(age_,1); age_=s.age;
    return CacheFill{bank_of(a),*victim,s.generation};
}
BankCache::Slot& BankCache::get(CacheFill f) {
    auto& s=banks_.at(f.bank).at(f.slot);
    if(s.generation!=f.generation) throw std::logic_error("stale Cache slot generation");
    return s;
}
const BankCache::Slot& BankCache::get(CacheFill f) const {
    const auto& s=banks_.at(f.bank).at(f.slot);
    if(s.generation!=f.generation) throw std::logic_error("stale Cache slot generation");
    return s;
}
void BankCache::finish_fill(CacheFill f) {
    auto& s=get(f); if(!s.filling) throw std::logic_error("Cache fill completed twice");
    s.filling=false; --filling_; if(!s.fill_valid) invalidate_slot(f,s);
}
void BankCache::cancel_fill(CacheFill f) { auto& s=get(f); if(!s.filling) throw std::logic_error("fill already ended");
    s.filling=false; --filling_; invalidate_slot(f,s); }
ReadResultLease BankCache::reference(CacheFill f,std::uint32_t offset) {
    if(offset>=dlu_bytes || offset%host_unit_bytes) throw std::invalid_argument("bad Cache fragment");
    auto& s=get(f); const ReadResultId id{checked_add(next_,1)};
    refs_.emplace(id,Ref{f,offset/host_unit_bytes}); if(s.references++==0) ++protected_; next_=id.value;
    s.age=checked_add(age_,1); age_=s.age;
    return ReadResultLease(*this,id);
}
ReadResultLease BankCache::pin_fill(CacheFill f,std::uint32_t offset) {
    if(!get(f).filling) throw std::logic_error("not a fill"); return reference(f,offset);
}
std::optional<ReadResultLease> BankCache::pin(PhysicalNandAddress a) {
    auto it=banks_.find(bank_of(a)); if(it==banks_.end()) return {};
    for(std::uint32_t i=0;i<2;++i) {
        const auto& s=it->second[i];
        if(!s.filling && s.tag && same_page(*s.tag,a))
            return reference({bank_of(a),i,s.generation},a.byte_offset);
    }
    return {};
}
void BankCache::store(ReadResultId id,DataToken token) {
    const auto& r=refs_.at(id); auto& s=get(r.slot);
    if(!s.filling) throw std::logic_error("cannot mutate a saved Cache result");
    s.data.at(r.fragment)=token;
}
DataToken BankCache::load(ReadResultId id) const {
    const auto& r=refs_.at(id); const auto& s=get(r.slot);
    if(s.filling) throw std::logic_error("Cache fill not finished");
    return s.data.at(r.fragment);
}
void BankCache::release(ReadResultId id) noexcept {
    const auto it=refs_.find(id); if(it==refs_.end()) return;
    const auto fill=it->second.slot;
    auto& s=get(fill);
    if(--s.references==0) {
        --protected_;
        retire_if_unused(fill,s);
    }
    refs_.erase(it);
}
void BankCache::invalidate(PhysicalBlockKey b) noexcept {
    auto bank=banks_.find(bank_of(b));
    if(bank==banks_.end()) return;
    for(std::uint32_t i=0;i<bank->second.size();++i) {
        auto& s=bank->second[i];
        if(s.tag && block_of(*s.tag)==b) invalidate_slot({bank->first,i,s.generation},s);
    }
}
void BankCache::invalidate_page(PhysicalNandAddress a) noexcept {
    auto it=banks_.find(bank_of(a)); if(it==banks_.end()) return;
    for(std::uint32_t i=0;i<it->second.size();++i) {
        auto& s=it->second[i];
        if(s.tag && same_page(*s.tag,a)) invalidate_slot({it->first,i,s.generation},s);
    }
}
void BankCache::invalidate_all() noexcept {
    for(auto& bank:banks_) for(std::uint32_t i=0;i<bank.second.size();++i) {
        auto& s=bank.second[i];
        invalidate_slot({bank.first,i,s.generation},s);
    }
}
std::size_t BankCache::used_bytes() const {
    std::size_t n=0; for(const auto& b:banks_) for(const auto& s:b.second)
        if(s.tag || s.filling || s.references) n+=dlu_bytes;
    return n;
}
} // namespace hbf_eventlab

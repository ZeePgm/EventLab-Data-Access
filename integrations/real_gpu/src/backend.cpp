#include "hbflab/backend.hpp"
#include "hbf_eventlab/data/read_lifecycle.hpp"
#include <algorithm>
#include <map>
#include <set>
namespace hbflab {
using namespace hbf_eventlab;
namespace {
void require(bool okay, const char *why) {
  if (!okay)
    throw std::runtime_error(why);
}
ResolvedSimulationConfiguration configuration(const BackendOptions &o) {
  if (o.geometry.host_channels != 1 || o.resident_fragments < 64 ||
      !o.max_events_per_batch)
    throw std::invalid_argument("one channel, at least 64 resident fragments "
                                "and a positive event budget required");
  SimulationConfiguration c;
  c.device.geometry = o.geometry;
  c.device.capabilities = {256, 4, false, true};
  c.device.selected = {o.outstanding, Tick{10000000},
                       o.geometry.block_group_dlus()};
  c.execution = o.timing;
  c.host.writes = o.write_mode;
  c.host.hints = ReadHintMode::AllRegular;
  c.host.max_resident_fragments = o.resident_fragments;
  c.host.max_logical_fragments = 1000000000;
  c.run.max_tick = std::nullopt;
  c.run.events = {o.max_events_per_batch, 100000, 100000};
  return resolve_configuration(c);
}
} // namespace
// Producer parent aggregation and logical snapshot ordering. The single Session
// owns Host/Device, command splitting, admission, retries and physical replay.
struct TimingBackend::Impl {
  struct Range {
    std::uint64_t address, bytes, content;
    ByteSlice source;
  };
  struct Parent {
    std::uint64_t sequence = 0, arrival = 0, logical = 0;
    bool write = false, built = false, wait_counted = false, released = false,
         initialization = false, counted = false, waiting_for_data_credit = false;
    std::set<std::uint64_t> blocks;
    std::vector<Range> ranges;
    std::vector<ReadSpan> spans;
    std::size_t next = 0, pending = 0, data_pending = 0;
    ByteSlice replacement;
    data::BlockReservation reservation;
    std::array<std::uint64_t, 64> tokens{};
    ReadResult result;
    bool done() const {
      return released && built && next == ranges.size() && !pending;
    }
    bool deliverable() const { return done() && !data_pending; }
  };
  BackendOptions options;
  data::WriteLifecycle* physical;
  data::ReadLifecycle* read_port;
  std::unique_ptr<SimulationSession> session;
  ReferenceAddressLayout layout;
  std::uint64_t allocated = 0, next_global = 0, next_parent = 0,
                last_arrival = 0, programs = 0, executed = 0;
  std::size_t parent_limit = 0;
  bool streaming = false, poisoned = false, pumping = false,
       logical_failure = false;
  BackendStats stats;
  std::map<std::uint64_t, std::shared_ptr<Parent>> parents;
  std::map<GlobalRequestId, std::shared_ptr<Parent>> globals;
  struct PendingData {
    std::shared_ptr<Parent> parent;
    std::size_t range;
  };
  std::map<GlobalRequestId, PendingData> data_globals;
  std::map<std::uint64_t, std::uint64_t> versions;
  std::vector<std::array<std::uint64_t, 64>> contents;
  std::vector<ByteSlice> page_sources;
  explicit Impl(BackendOptions o, data::WriteLifecycle* port, data::ReadLifecycle* reads = nullptr)
      : options(o), physical(port), read_port(reads),
        session(std::make_unique<SimulationSession>(configuration(o),o.model_statistics)),
        layout(o.geometry) {
    if (read_port)
      session->set_data_port(*read_port);
    else if (physical)
      session->set_data_port(*physical);
    if (o.fail_program || o.fail_program_after != UINT64_MAX)
      session->set_program_outcome([this](const auto &) {
        return options.fail_program || programs++ >= options.fail_program_after
                   ? ProgramOutcome::FailedReusable
                   : ProgramOutcome::Success;
      });
    session->set_completion_handler([this](const GlobalCompletion &e) {
      const auto found = globals.find(e.result.id);
      require(found != globals.end(), "unknown or duplicate Global completion");
      auto p = found->second;
      if (!p->write && options.on_model_read_finished)
        options.on_model_read_finished(e.result.id.value,e.at.value,e.result.state==LogicalResult::Success);
      globals.erase(found);
      --p->pending;
      ++stats.completed_globals;
      if (e.result.state != LogicalResult::Success) {
        logical_failure = true;
        // Stop the unregistered producer suffix. Accepted Globals keep running
        // until their final callbacks; a normal logical failure is not a
        // callback bug.
        for (auto &item : parents) {
          auto &abandoned = *item.second;
          abandoned.result.status = Status::BackendError;
          abandoned.result.bytes.clear();
          abandoned.next = abandoned.ranges.size();
          abandoned.built = abandoned.released = true;
        }
      }
      p->result.end_ps = std::max(p->result.end_ps, e.at.value);
      if (p->done() && p->write && p->result.status == Status::Ok) {
        contents.at(p->logical / 4096) = p->tokens;
        if (physical)
          page_sources.at(p->logical / 4096) = p->replacement;
        count_write(*p);
      }
      pump(true);
      session->request_yield();
    });
    session->set_input_capacity_handler([this](InputCapacity) {
      pump(true);
      session->request_yield();
    });
  }
  std::uint64_t now() const { return session->now().value; }
  void count_write(Parent& p) {
    if (!p.counted && !p.initialization && p.deliverable() && p.result.status == Status::Ok) {
      ++stats.writebacks;
      stats.replayed_pages += p.ranges.size();
      p.counted = true;
    }
  }
  void abandon_unregistered() {
    // The model still owns every accepted Global. Discard only producer
    // ranges that have never crossed Host registration.
    for (auto& entry : parents) {
      auto& p = *entry.second;
      if (p.built && p.next == p.ranges.size()) continue;
      p.result.status = Status::BackendError;
      p.result.bytes.clear();
      p.next = p.ranges.size();
      p.built = p.released = true;
      p.reservation = {};
    }
  }
  bool stop_physical_input() {
    if (!physical || !(read_port ? read_port->admission_stopped() : physical->admission_stopped())) return false;
    abandon_unregistered();
    return true;
  }
  // One admitted range represents unique, sector-aligned model work. Fan its
  // bytes out to every intersecting caller span without issuing another read.
  void copy_spans(const PendingData& pending, const std::vector<std::uint8_t>& bytes) {
    auto& p=*pending.parent;
    const auto& range=p.ranges.at(pending.range);
    require(bytes.size()==range.bytes,"physical read returned a partial model range");
    std::size_t out=0;
    for (const auto& span:p.spans) {
      const auto lo=std::max(range.address,span.logical);
      const auto hi=std::min(range.address+range.bytes,span.logical+span.bytes);
      if (lo<hi) {
        std::copy_n(bytes.data()+(lo-range.address),hi-lo,p.result.bytes.data()+out+(lo-span.logical));
        if(options.on_payload_memory)options.on_payload_memory("copy-spans",p.result.bytes.data(),hi-lo);
      }
      out+=span.bytes;
    }
  }
  bool collect_data() {
    if (!physical) return false;
    if (read_port) read_port->poll();
    else physical->poll();
    stop_physical_input();
    bool progress = false;
    for (auto i = data_globals.begin(); i != data_globals.end();) {
      if (globals.count(i->first)) { ++i; continue; }
      auto p = i->second.parent;
      if (p->write) {
        auto completion=physical->take(i->first);
        if (!completion) { ++i; continue; }
        if (completion->state!=data::WriteTicketState::Committed)
          p->result.status=Status::BackendError;
      } else {
        const auto* result=read_port->peek(i->first);
        if (!result) { ++i; continue; }
        if (result->state!=data::ReadTicketState::Ready) {
          p->result.status=Status::BackendError;
          p->result.bytes.clear();
        } else if (p->result.status==Status::Ok) {
          copy_spans(i->second,result->bytes);
        }
        require(read_port->consume(i->first),"physical result lost before consumption");
      }
      --p->data_pending;
      if (p->write) count_write(*p);
      i = data_globals.erase(i);
      progress = true;
    }
    return progress;
  }
  std::uint64_t block_base(std::uint64_t address) const {
    const auto t = layout.logical_view({0, LocalByteAddress{address}});
    return layout.encode_logical({t.block, 0, 0}).value;
  }
  std::vector<std::uint64_t> block_pages(std::uint64_t address) const {
    const auto t = layout.logical_view({0, LocalByteAddress{address}});
    std::vector<std::uint64_t> pages;
    for (std::uint32_t page = 0; page < options.geometry.pages_per_block;
         ++page) {
      const auto at = layout.encode_logical({t.block, page, 0}).value;
      if (at < allocated)
        pages.push_back(at);
    }
    return pages;
  }
  InputDisposition prepare_physical_write(Parent &p) {
    const auto block = block_base(p.logical);
    auto content = versions.at(block);
    std::map<std::uint64_t, std::pair<std::uint64_t, ByteSlice>> preceding;
    // Parents are indexed by producer ticket. Sequence defines write order.
    for (const auto& entry : parents) {
      const auto& older = *entry.second;
      if (!older.write || !older.blocks.count(block)) continue;
      content = std::max(content, older.ranges.front().content);
      auto& last = preceding[older.logical];
      if (older.sequence > last.first) last = {older.sequence, older.replacement};
    }
    const auto next_content = checked_add(content, 1);
    std::vector<DluKey> keys;
    for (auto at : block_pages(p.logical)) {
      auto source = page_sources.at(at / 4096);
      const auto queued = preceding.find(at);
      if (queued != preceding.end()) source = queued->second.second;
      if (at == p.logical) source = p.replacement;
      require(source.source && source.length == 4096, "missing initialized page in block snapshot");
      p.ranges.push_back({at, 4096, next_content, std::move(source)});
      keys.push_back({0, LocalDlu{at / 4096}});
    }
    auto result = physical->reserve_block(keys, next_content, p.reservation);
    p.built = result == InputDisposition::Registered;
    return result;
  }
  bool eligible(Parent &p) {
    if (p.arrival > now() || p.done())
      return false;
    p.released = true;
    for (const auto &item : parents) {
      const auto &older = *item.second;
      if (older.sequence >= p.sequence || older.done() ||
          (!older.write && !p.write))
        continue;
      for (auto block : p.blocks)
        if (older.blocks.count(block)) {
          if (!p.wait_counted) {
            p.wait_counted = true;
            ++stats.dependency_waits;
          }
          return false;
        }
    }
    if (!p.built) {
      if (p.write) {
        auto &content = versions.at(block_base(p.logical));
        content = checked_add(content, 1);
        for (auto at : block_pages(p.logical))
          p.ranges.push_back({at, 4096, content, {}});
      } else
        for (auto &r : p.ranges)
          r.content = versions.at(block_base(r.address));
      p.built = true;
    }
    return p.next < p.ranges.size();
  }
  void pump(bool feedback, std::optional<Tick> external_retry = {}) {
    if (logical_failure || stop_physical_input())
      return;
    if (pumping)
      return;
    pumping = true;
    try {
      for (const auto &item : parents) {
        auto p = item.second;
        if (external_retry && !p->waiting_for_data_credit)
          continue;
        if (!eligible(*p))
          continue;
        while (p->next < p->ranges.size()) {
          const auto &r = p->ranges[p->next];
          const auto capacity = session->input_capacity();
          if (capacity.limit &&
              r.bytes / 64 > capacity.limit - capacity.resident) {
            ++stats.backpressure;
            break;
          }
          const GlobalRequestId id{checked_add(next_global, 1)};
          GlobalRequest request{id, p->write ? Op::Write : Op::Read,
                                GlobalByteAddress{r.address}, r.bytes,
                                r.content};
          request.bytes_source = r.source;
          request.not_before = external_retry.value_or(session->now());
          request.offered_at = Tick{p->arrival};
          if (!p->write)
            request.expected_content = r.content;
          const auto admitted = feedback ? session->try_submit_feedback(request) : session->try_submit(request);
          if (admitted.disposition == InputDisposition::BackendError) {
            // The worker failed during admission. This Global has no model ID.
            abandon_unregistered();
            break;
          }
          require(admitted.disposition != InputDisposition::TooLarge,
                  "Global exceeds resident budget");
          if (admitted.disposition == InputDisposition::Backpressured) {
            // Host resident capacity was checked above. The physical port can
            // return credit after the model's last same-Tick feedback event.
            p->waiting_for_data_credit = physical != nullptr;
            ++stats.backpressure;
            break;
          }
          next_global = id.value;
          if (!p->write && options.on_read_registered)
            options.on_read_registered({item.first,p->arrival,id.value,r.address,r.bytes});
          p->waiting_for_data_credit = false;
          globals.emplace(id, p);
          if ((physical && p->write) || (read_port && !p->write)) {
            if (p->write && !p->next)
              versions.at(block_base(p->logical)) = r.content;
            data_globals.emplace(id, PendingData{p,p->next});
            ++p->data_pending;
          }
          ++p->pending;
          ++p->next;
          if (physical && p->next == p->ranges.size())
            p->reservation = {};
          ++stats.registered_globals;
          stats.registered_fragments += r.bytes / 64;
          stats.peak_registered_globals =
              std::max(stats.peak_registered_globals, globals.size());
          stats.peak_resident_fragments =
              std::max(stats.peak_resident_fragments,
                       session->input_capacity().resident);
        }
      }
      pumping = false;
    } catch (...) {
      pumping = false;
      throw;
    }
  }
  void continue_feedback() {
    pump(true);
    if (globals.empty() &&
        std::all_of(parents.begin(), parents.end(),
                    [](const auto &p) { return p.second->done(); }))
      session->request_yield();
  }
  void limits() {
    auto r = session->run_limits();
    r.events.total_events = checked_add(executed, options.max_events_per_batch);
    session->set_run_limits(r);
  }
  void report(const SessionReport &r) {
    executed = r.run.events;
    if (r.run.status == RunStatus::LimitReached ||
        r.run.status == RunStatus::ModelError ||
        r.run.status == RunStatus::ImplementationError ||
        r.run.status == RunStatus::Stalled)
      throw std::runtime_error(std::string(to_string(r.run.status)) + ": " +
                               r.run.explanation);
  }
  void drain_logical_failure() {
    if (!logical_failure)
      return;
    session->close_input();
    stats.input_closed = true;
    SessionReport final = session->run_to_completion();
    report(final);
    while (final.feedback_yield) {
      final = session->run_to_completion();
      report(final);
    }
    require(final.run.status == RunStatus::Completed && globals.empty() &&
                final.run.host.drained() && final.run.device.drained(),
            "logical failure left registered work undrained");
    throw std::runtime_error(
        "Host final logical failure; registered work drained");
  }
  bool advance(std::uint64_t bound) {
    require(!poisoned, "backend is poisoned");
    const bool byte_progress = collect_data();
    if (now() >= bound)
      return byte_progress;
    try {
      bool ready = false;
      std::optional<std::uint64_t> arrival;
      for (const auto &item : parents)
        if (!item.second->done()) {
          if (item.second->arrival <= now())
            ready = true;
          else if (!arrival || item.second->arrival < *arrival)
            arrival = item.second->arrival;
        }
      if (ready) {
        if (session->accepts_at_floor())
          pump(false);
        else if (session->can_resume_feedback())
          session->resume_feedback([this] { continue_feedback(); });
        else if (physical && now()+1 < bound) {
          const auto scheduled = session->next_event_time();
          if (!scheduled || scheduled->value > now())
            pump(false,Tick{now()+1});
        }
      }
      const auto before = executed;
      const auto next = session->next_event_time();
      if (arrival && *arrival < bound && (!next || *arrival <= next->value)) {
        if (*arrival > now())
          report(session->advance_before(Tick{*arrival}));
        drain_logical_failure();
        if (session->accepts_at_floor())
          pump(false);
        else if (session->can_resume_feedback())
          session->resume_feedback([this] { continue_feedback(); });
        return true;
      }
      // A queued parent is external input to the session. Even when a device
      // event comes first, stop before processing events at that arrival tick.
      if (arrival)
        bound = std::min(bound, *arrival);
      if (!next || next->value >= bound)
        return byte_progress;
      if (bound == UINT64_MAX)
        report(session->advance_until_yield());
      else
        report(session->advance_before(Tick{bound}));
      drain_logical_failure();
      return executed != before;
    } catch (...) {
      poisoned = true;
      throw;
    }
  }
  std::shared_ptr<Parent> make_read(const TimedRead &input) {
    auto p = std::make_shared<Parent>();
    p->arrival = input.arrival_ps;
    p->result = {Status::Ok, input.arrival_ps, input.arrival_ps, 0};
    if (read_port) {
      std::size_t size=0;
      for (const auto& span:input.spans) size+=span.bytes;
      p->result.bytes.resize(size);
      if(options.on_payload_memory)options.on_payload_memory("allocate-parent",p->result.bytes.data(),p->result.bytes.capacity());
      p->spans=input.spans;
    }
    std::set<std::uint64_t> sectors;
    for (const auto &span : input.spans)
      for (auto sector = span.logical / 64;
           sector <= (span.logical + span.bytes - 1) / 64; ++sector)
        sectors.insert(sector);
    for (auto sector : sectors) {
      const auto address = sector * 64;
      p->blocks.insert(block_base(address));
      if (!p->ranges.empty() &&
          p->ranges.back().address + p->ranges.back().bytes == address &&
          address % 4096)
        p->ranges.back().bytes += 64;
      else
        p->ranges.push_back({address, 64, 0, {}});
    }
    if (read_port) {
      const auto max_fragments=read_port->limits().max_fragments;
      for (const auto& range : p->ranges) {
        if (range.bytes / host_unit_bytes > max_fragments)
          throw std::length_error("TooLarge: a read Global exceeds the configured physical fragment limit");
      }
    }
    p->result.sectors = static_cast<std::uint32_t>(sectors.size());
    if (p->ranges.empty())
      p->built = true;
    return p;
  }
  void register_read(std::uint64_t id,const std::shared_ptr<Parent>& p) {
    const auto sequence=checked_add(next_parent,1);
    parents.emplace(id,p);
    p->sequence=next_parent=sequence;
    if (p->result.sectors) ++stats.requests;
    stats.sectors+=p->result.sectors;
  }
  bool valid(const TimedRead &input) const {
    if (input.spans.size() > max_spans)
      return false;
    std::uint64_t bytes = 0;
    for (const auto &span : input.spans) {
      bytes = checked_add(bytes, span.bytes);
      if (!span.bytes || span.bytes > max_read_bytes ||
          span.logical >= allocated || span.bytes > allocated - span.logical)
        return false;
    }
    return bytes <= max_read_bytes;
  }
  void wait() {
    for (;;) {
      while (advance(UINT64_MAX)) {}
      if (!physical || data_globals.empty()) break;
      // Only synchronous callers block here, outside simulation callbacks.
      // Streaming consumers call the nonblocking advance path.
      if (read_port) read_port->drain_io();
      else physical->drain_io();
      if (!collect_data()) break;
    }
    require(std::all_of(parents.begin(), parents.end(),
                        [](const auto &p) { return p.second->deliverable(); }),
            "unfinished parent with no progress");
  }
};
TimingBackend::TimingBackend(BackendOptions o)
    : impl_(std::make_unique<Impl>(o, nullptr)) {}
TimingBackend::TimingBackend(BackendOptions o, data::WriteLifecycle& data)
    : impl_(std::make_unique<Impl>(o, &data)) {}
TimingBackend::TimingBackend(BackendOptions o, data::ReadLifecycle& data)
    : impl_(std::make_unique<Impl>(o, &data.write_port(), &data)) {}
TimingBackend::~TimingBackend() = default;
std::uint64_t TimingBackend::now_ps() const { return impl_->now(); }
bool TimingBackend::drained() const {
  const auto &s = *impl_;
  return !s.poisoned && s.parents.empty() && s.globals.empty() && s.data_globals.empty() &&
         s.session->host().activity().drained() &&
         s.session->device().activity().drained() &&
         !s.session->next_event_time();
}
BackendStats TimingBackend::statistics() const {
  auto out = impl_->stats;
  out.device = impl_->session->device().statistics();
  out.host = impl_->session->host().statistics();
  return out;
}
std::uint64_t TimingBackend::reserve(std::uint64_t bytes) {
  require(!impl_->physical, "physical initialization requires explicit input bytes");
  return reserve_impl(bytes, {});
}
std::uint64_t TimingBackend::reserve_bytes(const std::uint8_t* initial, std::size_t bytes) {
  require(impl_->physical && initial, "physical initialization requires a data port and source");
  return reserve_pages(bytes, [initial](std::size_t offset, std::uint8_t* page) {
    std::copy_n(initial + offset, 4096, page);
  });
}
std::uint64_t TimingBackend::reserve_pages(std::size_t bytes, const PageReader& read) {
  require(impl_->physical && read, "physical initialization requires a data port and reader");
  return reserve_impl(bytes, read);
}
bool TimingBackend::poisoned() const noexcept { return impl_->poisoned; }
std::uint64_t TimingBackend::reserve_impl(std::uint64_t bytes, const PageReader& read) {
  auto &s = *impl_;
  require(!s.streaming && !s.poisoned && !s.stats.input_closed,
          "backend unavailable for reservation");
  if (!bytes || bytes % 4096 ||
      bytes > s.options.geometry.channel_bytes() - s.allocated)
    throw std::invalid_argument("reservation must fit whole DLUs");
  const auto base = s.allocated;
  std::vector<ByteSlice> captured;
  std::vector<data::BlockReservation> reserved;
  if (s.physical) {
    if (s.physical->stop_reason()) throw data::SsdStopped();
    // Every registered logical page keeps one immutable source until the backend closes.
    if (checked_add(base, bytes) > s.physical->limits().capture_bytes)
      throw std::length_error("registered pages exceed the initialization capture limit");
    auto snapshots = s.physical->capture_pages(static_cast<std::size_t>(bytes), read);
    if (!snapshots) throw InitializationBackpressure("initialization capture credit is in use");
    captured = std::move(*snapshots);
    std::map<std::uint64_t, std::vector<DluKey>> by_content;
    for (std::uint64_t offset = 0; offset < bytes; offset += 4096) {
      const auto address = base + offset;
      const auto known = s.versions.find(s.block_base(address));
      const auto content = known == s.versions.end() ? 1 : known->second;
      by_content[content].push_back({0, LocalDlu{address / 4096}});
    }
    for (const auto& item : by_content) {
      reserved.emplace_back();
      const auto disposition = s.physical->reserve_block(item.second, item.first, reserved.back());
      if (disposition == InputDisposition::BackendError) throw data::SsdStopped();
      if (disposition == InputDisposition::Backpressured)
        throw InitializationBackpressure("initialization storage capacity is in use");
      if (disposition != InputDisposition::Registered)
        throw std::length_error("initialization requires capacity for the complete allocation");
    }
    s.page_sources.reserve(static_cast<std::size_t>((base + bytes) / 4096));
  }
  try {
    for (std::uint64_t offset = 0; offset < bytes; offset += 4096) {
      s.limits();
      auto p = std::make_shared<Impl::Parent>();
      p->sequence = ++s.next_parent;
      p->arrival = now_ps();
      p->write = true;
      p->initialization = true;
      p->built = true;
      p->logical = base + offset;
      auto &content = s.versions[s.block_base(base + offset)];
      if (!content)
        content = 1;
      if (s.physical) {
        p->replacement = captured.at(static_cast<std::size_t>(offset / 4096));
        s.page_sources.emplace_back();
      }
      p->ranges.push_back({base + offset, 4096, content, p->replacement});
      p->result = {Status::Ok, now_ps(), now_ps(), 0};
      for (unsigned i = 0; i < 64; ++i)
        p->tokens[i] = (base + offset) / 64 + i + 1;
      s.contents.push_back({});
      s.parents.emplace(1, p);
      s.wait();
      require(p->result.status == Status::Ok, "physical initialization failed");
      s.parents.clear();
    }
    s.allocated += bytes;
  } catch (...) {
    s.poisoned = true;
    throw;
  }
  return base;
}
std::vector<ReadResult>
TimingBackend::read_batch(const std::vector<TimedRead> &inputs) {
  auto &s = *impl_;
  require(!s.streaming && !s.poisoned && !s.stats.input_closed,
          "backend unavailable for synchronous reads");
  if (inputs.empty() || inputs.size() > max_threads)
    throw std::invalid_argument("invalid parent count");
  if (s.stop_physical_input())
    return std::vector<ReadResult>(inputs.size(), {Status::BackendError, now_ps(), now_ps(), 0});
  auto previous = now_ps();
  bool invalid = false;
  for (const auto &input : inputs) {
    if (input.arrival_ps < previous || input.arrival_ps == UINT64_MAX)
      throw std::invalid_argument("unsorted or late arrival");
    previous = input.arrival_ps;
    invalid |= !s.valid(input);
  }
  if (invalid)
    return std::vector<ReadResult>(
        inputs.size(), {Status::InvalidRange, now_ps(), now_ps(), 0});
  std::vector<std::shared_ptr<Impl::Parent>> work;
  work.reserve(inputs.size());
  for (const auto &input : inputs)
    work.push_back(s.make_read(input));
  s.limits();
  for (std::size_t i=0;i<work.size();++i)
    s.register_read(i+1,work[i]);
  try {
    s.wait();
  } catch (...) {
    s.poisoned = true;
    throw;
  }
  std::vector<ReadResult> results;
  results.reserve(work.size());
  for (const auto& p : work)
    results.push_back(std::move(p->result));
  s.parents.clear();
  return results;
}
ReadResult TimingBackend::read(std::uint64_t logical, std::uint32_t bytes,
                               std::uint64_t gap) {
  return read_batch({{checked_add(now_ps(), gap), {{logical, bytes}}}}).front();
}
WriteResult
TimingBackend::write_page(std::uint64_t logical,
                          const std::array<std::uint64_t, 64> &tokens) {
  require(!impl_->physical, "physical write requires a page of bytes");
  return write_impl(logical, tokens, nullptr);
}
WriteResult TimingBackend::write_page_bytes(std::uint64_t logical, const std::uint8_t* page, std::size_t bytes) {
  require(impl_->physical && page && bytes == 4096, "physical write requires one complete page");
  return write_impl(logical, {}, page);
}
WriteResult TimingBackend::write_impl(std::uint64_t logical, const std::array<std::uint64_t, 64>& tokens,
                                      const std::uint8_t* page) {
  auto &s = *impl_;
  require(!s.streaming && !s.poisoned && !s.stats.input_closed,
          "backend unavailable for synchronous writes");
  if (logical % 4096 || logical >= s.allocated)
    throw std::invalid_argument("write requires a reserved page");
  auto p = std::make_shared<Impl::Parent>();
  p->write = true;
  p->logical = logical;
  p->tokens = tokens;
  p->arrival = now_ps();
  p->blocks.insert(s.block_base(logical));
  if (s.physical) {
    auto slice = s.physical->try_capture(page, 4096);
    if (!slice) {
      if (s.physical->stop_reason()) return {Status::BackendError, now_ps(), now_ps(), 0};
      throw std::length_error("no capture credit for physical write");
    }
    p->replacement = std::move(*slice);
    const auto disposition = s.prepare_physical_write(*p);
    if (disposition == InputDisposition::BackendError) return {Status::BackendError, now_ps(), now_ps(), 0};
    if (disposition != InputDisposition::Registered)
      throw std::length_error("no capacity for a complete block snapshot");
  }
  s.limits();
  p->sequence = ++s.next_parent;
  p->result = {Status::Ok, now_ps(), now_ps(), 0};
  s.parents.emplace(1, p);
  try {
    s.wait();
  } catch (...) {
    s.poisoned = true;
    throw;
  }
  WriteResult result{p->result.status, p->result.begin_ps, p->result.end_ps,
                     static_cast<std::uint32_t>(p->ranges.size())};
  s.parents.clear();
  return result;
}
void TimingBackend::begin_stream(std::size_t limit) {
  auto &s = *impl_;
  require(!s.streaming && drained() && !s.stats.input_closed,
          "stream requires drained backend");
  if (!limit || limit > 8192)
    throw std::invalid_argument("invalid parent bound");
  s.limits();
  s.streaming = true;
  s.parent_limit = limit;
  s.last_arrival = now_ps();
}
void TimingBackend::submit_read(std::uint64_t id, const TimedRead &input) {
  auto &s = *impl_;
  require(s.streaming && !s.poisoned, "no valid stream");
  if (s.stop_physical_input()) throw data::SsdStopped();
  if (!id || s.parents.count(id) || s.parents.size() >= s.parent_limit ||
      input.arrival_ps == UINT64_MAX || input.arrival_ps < s.last_arrival ||
      input.arrival_ps <= now_ps() || input.spans.empty() || !s.valid(input))
    throw std::invalid_argument("invalid stream read");
  auto p = s.make_read(input);
  s.register_read(id,p);
  s.last_arrival = input.arrival_ps;
}
void TimingBackend::submit_write(std::uint64_t id, std::uint64_t arrival,
                                 std::uint64_t logical,
                                 const std::array<std::uint64_t, 64> &tokens) {
  require(!impl_->physical, "physical write requires a page of bytes");
  submit_write_impl(id, arrival, logical, tokens, nullptr);
}
InputDisposition TimingBackend::submit_write_bytes(std::uint64_t id, std::uint64_t arrival,
    std::uint64_t logical, const std::uint8_t* page, std::size_t bytes) {
  require(impl_->physical && page && bytes == 4096, "physical write requires one complete page");
  return submit_write_impl(id, arrival, logical, {}, page);
}
InputDisposition TimingBackend::submit_write_impl(std::uint64_t id, std::uint64_t arrival,
    std::uint64_t logical, const std::array<std::uint64_t, 64>& tokens, const std::uint8_t* page) {
  auto &s = *impl_;
  require(s.streaming && !s.poisoned, "no valid stream");
  if (s.stop_physical_input()) return InputDisposition::BackendError;
  if (!id || s.parents.count(id) || s.parents.size() >= s.parent_limit ||
      arrival == UINT64_MAX || arrival < s.last_arrival ||
      arrival <= now_ps() || logical % 4096 || logical >= s.allocated)
    throw std::invalid_argument("invalid stream write");
  auto p = std::make_shared<Impl::Parent>();
  p->write = true;
  p->logical = logical;
  p->tokens = tokens;
  p->arrival = arrival;
  p->blocks.insert(s.block_base(logical));
  if (s.physical) {
    // Initialized application pages hold their immutable sources while the
    // next replacement is captured.
    if (checked_add(s.allocated, 4096) > s.physical->limits().capture_bytes)
      return InputDisposition::TooLarge;
    auto slice = s.physical->try_capture(page, 4096);
    if (!slice) return s.physical->stop_reason() ? InputDisposition::BackendError
                                                 : InputDisposition::Backpressured;
    p->replacement = std::move(*slice);
    const auto disposition = s.prepare_physical_write(*p);
    if (disposition != InputDisposition::Registered) return disposition;
  }
  p->sequence = ++s.next_parent;
  p->result = {Status::Ok, arrival, arrival, 0};
  s.parents.emplace(id, p);
  s.last_arrival = arrival;
  return InputDisposition::Registered;
}
bool TimingBackend::advance_before(std::uint64_t bound) {
  require(impl_->streaming, "no stream");
  return impl_->advance(bound);
}
std::vector<StreamReadResult> TimingBackend::take_completed() {
  auto &s = *impl_;
  require(s.streaming && !s.poisoned, "no valid stream");
  s.collect_data();
  std::vector<StreamReadResult> out;
  for (auto i = s.parents.begin(); i != s.parents.end();)
    if (!i->second->write && i->second->deliverable()) {
      out.push_back({i->first, std::move(i->second->result)});
      i = s.parents.erase(i);
    } else
      ++i;
  return out;
}
std::vector<StreamWriteResult> TimingBackend::take_completed_writes() {
  auto &s = *impl_;
  require(s.streaming && !s.poisoned, "no valid stream");
  s.collect_data();
  std::vector<StreamWriteResult> out;
  for (auto i = s.parents.begin(); i != s.parents.end();) {
    auto p = i->second;
    if (p->write && p->deliverable()) {
      out.push_back({i->first,
                     {p->result.status, p->result.begin_ps, p->result.end_ps,
                      static_cast<std::uint32_t>(p->ranges.size())}});
      i = s.parents.erase(i);
    } else
      ++i;
  }
  return out;
}
void TimingBackend::end_stream() {
  auto &s = *impl_;
  require(s.streaming && drained(), "stream has unfinished work/results");
  s.streaming = false;
}
void TimingBackend::finish() {
  auto &s = *impl_;
  require(!s.streaming && drained(),
          "finish requires drained producers and media");
  if (s.stats.input_closed)
    return;
  s.session->close_input();
  const auto r = s.session->run_to_completion();
  s.report(r);
  require(r.run.status == RunStatus::Completed && r.run.workload_success &&
              r.run.host.drained() && r.run.device.drained(),
          "closed session failed to drain");
  s.stats.input_closed = true;
}
} // namespace hbflab

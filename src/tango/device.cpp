// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include <tango-ucx/tango.h>
#include <transport.h>
#include <wire.h>

#include <tango/tango.h>

#include <algorithm>
#include <cctype>
#include <condition_variable>
#include <deque>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <pthread.h>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <thread>

namespace TangoUcx
{
namespace
{
// Pushes a device's Begun and Ended as Tango change events of UcxStream and UcxEnded. The
// publisher's thread only queues them: a push takes the device's monitor, which a command may
// hold for seconds, and that must not hold up the frames.
class Pusher
{
  public:
    explicit Pusher(Tango::DeviceImpl &device) : thread_([this, &device] { run(device); }) {}
    ~Pusher()
    {
        {
            std::lock_guard lock(m_);
            stop_ = true;
        }
        cv_.notify_one();
        thread_.join();
    }
    void queue(const InstanceEvent &event)
    {
        {
            std::lock_guard lock(m_);
            events_.push_back(event);
        }
        cv_.notify_one();
    }

  private:
    void run(Tango::DeviceImpl &device)
    {
        pthread_setname_np(pthread_self(), "tango-ucx-push");
        for(;;)
        {
            InstanceEvent event;
            {
                std::unique_lock lock(m_);
                cv_.wait(lock, [&] { return stop_ || !events_.empty(); });
                if(events_.empty())
                    return; // stopping, and every event queued before it was pushed
                event = std::move(events_.front());
                events_.pop_front();
            }
            const char *name = event.kind == InstanceEvent::Kind::Begun ? "UcxStream" : "UcxEnded";
            try
            {
                auto *value = new Tango::DevString(Tango::string_dup(event.document.c_str()));
                device.push_change_event(name, value, 1, 0, true); // Tango frees the value
            }
            catch(const Tango::DevFailed &e)
            {
                std::cerr << device.get_name() << ": " << name
                          << " change event not pushed: " << e.errors[0].desc.in() << std::endl;
            }
            catch(const std::exception &e)
            {
                std::cerr << device.get_name() << ": " << name
                          << " change event not pushed: " << e.what() << std::endl;
            }
        }
    }
    std::mutex m_;
    std::condition_variable cv_;
    std::deque<InstanceEvent> events_;
    bool stop_ = false;
    std::thread thread_; // last: it starts once the rest is made
};
struct Registry
{
    std::shared_mutex m;
    std::map<const Tango::DeviceImpl *, Publisher *> publishers;
    std::map<const Tango::DeviceImpl *, std::shared_ptr<Pusher>> pushers;
};
Registry &registry()
{
    static Registry r;
    return r;
}
// Holds the registry's shared lock while f runs, so detach_publisher waits for it.
template <class F> auto with_publisher(Tango::DeviceImpl *device, F f)
{
    auto &r = registry();
    std::shared_lock l(r.m);
    auto it = r.publishers.find(device);
    if(it == r.publishers.end())
        Tango::Except::throw_exception("UcxUnavailable",
                                       "no UCX publisher is attached to this device", "tango-ucx");
    try
    {
        return f(*it->second);
    }
    catch(const std::exception &e)
    {
        Tango::Except::throw_exception("UcxFailed", e.what(), "tango-ucx");
    }
}

std::string command_reply(Tango::DeviceImpl *device, std::string_view document)
{
    auto &r = registry();
    std::shared_lock l(r.m);
    auto it = r.publishers.find(device);
    if(it == r.publishers.end())
        return wire::format(wire::Reply{wire::Finished});
    try
    {
        return transport::handle(*it->second, document);
    }
    catch(const std::exception &e)
    {
        Tango::Except::throw_exception("UcxFailed", e.what(), "tango-ucx");
    }
}

class UcxCommand : public Tango::Command
{
  public:
    UcxCommand(const std::string &name, const char *marker)
        : Tango::Command(name, Tango::DEV_STRING, Tango::DEV_STRING, marker,
                         "a tango-ucx-reply JSON document", Tango::OPERATOR)
    {
    }
    CORBA::Any *execute(Tango::DeviceImpl *device, const CORBA::Any &in) override
    {
        const char *document = nullptr;
        extract(in, document);
        auto reply = command_reply(device, document);
        return insert(reply.c_str());
    }
};

// A scalar DevString attribute holding one JSON document.
class DocumentAttr : public Tango::Attr
{
  public:
    DocumentAttr(const char *name, std::string (*get)(const Publisher &))
        : Tango::Attr(name, Tango::DEV_STRING, Tango::READ), get_(get)
    {
    }
    void read(Tango::DeviceImpl *device, Tango::Attribute &a) override
    {
        auto doc = with_publisher(device, [&](Publisher &p) { return get_(p); });
        a.set_value(new Tango::DevString(Tango::string_dup(doc.c_str())), 1, 0, true);
    }

  private:
    std::string (*get_)(const Publisher &);
};
template <class T> class HealthAttr : public Tango::Attr
{
  public:
    HealthAttr(const char *name, long type, T (*get)(const Health &))
        : Tango::Attr(name, type, Tango::READ), get_(get)
    {
    }
    void read(Tango::DeviceImpl *device, Tango::Attribute &a) override
    {
        auto v = with_publisher(device, [&](Publisher &p) { return get_(p.health()); });
        a.set_value(new T(v), 1, 0, true);
    }

  private:
    T (*get_)(const Health &);
};
void add(std::vector<Tango::Attr *> &list, Tango::Attr *attr, const char *description)
{
    Tango::UserDefaultAttrProp properties;
    properties.set_description(description);
    attr->set_default_properties(properties);
    list.push_back(attr);
}
std::string lower(std::string s)
{
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c) { return char(std::tolower(c)); });
    return s;
}
} // namespace

void install_ucx_commands(std::vector<Tango::Command *> &list, std::string_view prefix)
{
    std::string open = std::string(prefix) + "Open", close = std::string(prefix) + "Close";
    for(auto *command : list)
        if(command && (lower(command->get_name()) == lower(open) ||
                       lower(command->get_name()) == lower(close)))
            throw std::invalid_argument("the device already has a command named " +
                                        command->get_name());
    list.push_back(new UcxCommand(open, wire::k_open_marker));
    list.push_back(new UcxCommand(close, wire::k_close_marker));
}
void install_ucx_attributes(std::vector<Tango::Attr *> &list)
{
    using U64 = Tango::DevULong64;
    using U32 = Tango::DevULong;
    // Both push change events: UcxStream as each instance begins, UcxEnded as each ends.
    auto *stream = new DocumentAttr("UcxStream", transport::ucx_stream);
    stream->set_change_event(true, false);
    add(list, stream, "The UCX stream: a tango-ucx-stream JSON document");
    auto *ended = new DocumentAttr("UcxEnded", transport::ucx_ended);
    ended->set_change_event(true, false);
    add(list, ended,
        "The latest publisher instance to end, once no session is owed an End: a "
        "tango-ucx-ended JSON document");
    add(list, new DocumentAttr("UcxSessions", transport::ucx_sessions),
        "The sessions, sampled with Health: a tango-ucx-sessions JSON document");
    add(list, new DocumentAttr("UcxTopology", transport::ucx_topology),
        "Publisher topology sampled on its progress thread: CPU, NUMA, ring and network devices "
        "as JSON");
    add(list,
        new HealthAttr<U64>("UcxPublished", Tango::DEV_ULONG64,
                            [](const Health &h) { return U64(h.frames); }),
        "Frames published by this publisher instance");
    add(list,
        new HealthAttr<U64>("UcxSkipped", Tango::DEV_ULONG64,
                            [](const Health &h) { return U64(h.skipped); }),
        "Frames latest sessions skipped");
    add(list,
        new HealthAttr<U32>("UcxPressure", Tango::DEV_ULONG,
                            [](const Health &h) { return U32(h.pressure_from); }),
        "The UcxSessions ordinal of the every or pull session the device waits for; 0: none");
    add(list,
        new HealthAttr<U32>("UcxEvery", Tango::DEV_ULONG,
                            [](const Health &h) { return U32(h.every); }),
        "Every and pull sessions that are open and not retiring: what a start fence counts");
    add(list,
        new HealthAttr<U32>("UcxFailedEvery", Tango::DEV_ULONG,
                            [](const Health &h) { return U32(h.failed_every); }),
        "Every and pull sessions that ended without the subscriber closing them");
}
void attach_publisher(Tango::DeviceImpl &device, Publisher &publisher)
{
    auto pusher = std::make_shared<Pusher>(device);
    {
        std::unique_lock l(registry().m);
        registry().publishers[&device] = &publisher;
        registry().pushers[&device] = pusher;
    }
    publisher.on_instance([pusher](const InstanceEvent &event) { pusher->queue(event); });
    // An instance that began before the attach told nobody: its UcxStream is pushed now. A
    // follower keys instances by ID, so a push that repeats a Begun is harmless.
    try
    {
        auto stream = transport::ucx_stream(publisher);
        auto offer = transport::parse_ucx_stream(stream);
        pusher->queue({InstanceEvent::Kind::Begun, offer.instance_id, 0, std::move(stream)});
    }
    catch(const std::runtime_error &) // no instance yet
    {
    }
}
// The pusher is joined outside the registry's lock. It may wait for the device's monitor, which
// whoever detaches may hold: then a push gives up after Tango's monitor timeout.
void detach_publisher(Tango::DeviceImpl &device)
{
    Publisher *publisher = nullptr;
    std::shared_ptr<Pusher> pusher;
    {
        std::unique_lock l(registry().m);
        if(auto it = registry().publishers.find(&device); it != registry().publishers.end())
            publisher = it->second;
        registry().publishers.erase(&device);
        if(auto it = registry().pushers.find(&device); it != registry().pushers.end())
            pusher = std::move(it->second);
        registry().pushers.erase(&device);
    }
    if(publisher)
        publisher->on_instance({}); // no event is queued after this
    pusher.reset();
}
} // namespace TangoUcx

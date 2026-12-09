// archive_link.hpp — інтерфейс «мосту» Broker <-> Archive (другий IPC).
// Broker залежить ТІЛЬКИ від цього інтерфейсу. Учасник 3 робить клас PipeArchiveLink
// (CreatePipe/CreateProcessW), який реалізує ArchiveLink, і підставляє його в main().
// Поки його немає — працює StubArchive (усе в пам'яті, без другого IPC).
#pragma once

#include <mutex>
#include <set>
#include <string>

enum class ArchiveStatus { Ok, Duplicate, HelperError };

class ArchiveLink {
public:
    virtual ~ArchiveLink() = default;

    // Передати подію в Archive і дочекатися ACK.
    // Ok — Archive записав подію; Duplicate — event_id уже був; HelperError — EOF/помилка/тайм-аут.
    // Метод може блокуватися; Broker викликає його БЕЗ утримання м'ютекса стану.
    virtual ArchiveStatus publish(const std::string& id, const std::string& topic,
                                  const std::string& value) = 0;

    // PROBE: token має пройти через Archive і повернутися в echoed. false = HELPER_ERROR.
    virtual bool probe(const std::string& token, std::string& echoed) = 0;
};

// Заглушка для розробки Broker без Archive.
class StubArchive : public ArchiveLink {
public:
    ArchiveStatus publish(const std::string& id, const std::string&, const std::string&) override {
        std::lock_guard<std::mutex> lk(m_);
        return ids_.insert(id).second ? ArchiveStatus::Ok : ArchiveStatus::Duplicate;
    }
    bool probe(const std::string& token, std::string& echoed) override {
        echoed = token;
        return true;
    }

private:
    std::mutex m_;
    std::set<std::string> ids_;
};

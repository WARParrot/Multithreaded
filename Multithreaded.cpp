#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <deque>
#include <future>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#ifdef _WIN32
#include <windows.h>
#endif

using namespace std;
using namespace chrono_literals;

atomic<bool> g_stopRequested(false);

#ifdef _WIN32
BOOL WINAPI consoleCtrlHandler(DWORD ctrlType) {
    if (ctrlType == CTRL_C_EVENT ||
        ctrlType == CTRL_BREAK_EVENT ||
        ctrlType == CTRL_CLOSE_EVENT) {
        g_stopRequested.store(true);
        return TRUE;
    }

    return FALSE;
}
#else
void signalHandler(int) {
    g_stopRequested.store(true);
}
#endif

class SafeCout {
public:
    void print(const string& text) {
        lock_guard<mutex> lock(mutex_);
        cout << text << endl;
    }

private:
    mutex mutex_;
};

long long nowMs() {
    return chrono::duration_cast<chrono::milliseconds>(
        chrono::steady_clock::now().time_since_epoch()
    ).count();
}

struct Job {
    int id;
    int group;
    int priority;

    Job() : id(0), group(0), priority(1) {}
};

struct JobResult {
    bool hasJob;
    Job job;

    JobResult() : hasJob(false), job() {}
    JobResult(bool hasJobValue, const Job& jobValue) : hasJob(hasJobValue), job(jobValue) {}
};

template <class T>
future<T> makeReadyFuture(const T& value) {
    promise<T> promise;
    future<T> future = promise.get_future();
    promise.set_value(value);
    return future;
}

enum class CommandType {
    Produce,
    Request,
    Stop
};

struct Command {
    CommandType type;
    Job job;
    int group;

    shared_ptr<promise<bool>> producePromise;
    shared_ptr<promise<JobResult>> requestPromise;

    Command() : type(CommandType::Stop), job(), group(0) {}

    static Command makeProduce(const Job& newJob, const shared_ptr<promise<bool>>& promise) {
        Command command;
        command.type = CommandType::Produce;
        command.job = newJob;
        command.producePromise = promise;
        return command;
    }

    static Command makeRequest(int groupIndex, const shared_ptr<promise<JobResult>>& promise) {
        Command command;
        command.type = CommandType::Request;
        command.group = groupIndex;
        command.requestPromise = promise;
        return command;
    }

    static Command makeStop() {
        Command command;
        command.type = CommandType::Stop;
        return command;
    }
};

class CommandMailbox {
public:
    void push(const Command& command) {
        {
            lock_guard<mutex> lock(mutex_);
            commands_.push_back(command);
        }

        cv_.notify_one();
    }

    Command waitPop() {
        unique_lock<mutex> lock(mutex_);

        cv_.wait(lock, [this] { return !commands_.empty(); });

        Command command = commands_.front();
        commands_.pop_front();

        return command;
    }

    bool tryPop(Command& command) {
        lock_guard<mutex> lock(mutex_);

        if (commands_.empty()) {
            return false;
        }

        command = commands_.front();
        commands_.pop_front();

        return true;
    }

private:
    mutex mutex_;
    condition_variable cv_;
    deque<Command> commands_;
};

class Dispatcher {
public:
    Dispatcher(int capacity, int groupCount, SafeCout& output) : capacity_(capacity), pendingWork_(groupCount), output_(output) {}

    void start() {
        thread_ = thread(&Dispatcher::run, this);
    }

    void stop() {
        bool expected = true;

        if (accepting_.compare_exchange_strong(expected, false)) {
            mailbox_.push(Command::makeStop());
        }
    }

    void join() {
        if (thread_.joinable()) {
            thread_.join();
        }
    }

    future<bool> submitJob(const Job& job) {
        if (!accepting_.load()) {
            return makeReadyFuture<bool>(false);
        }

        shared_ptr<promise<bool>> promise(new std::promise<bool>());

        future<bool> future = promise->get_future();

        mailbox_.push(Command::makeProduce(job, promise));

        return future;
    }

    future<JobResult> requestJob(int group) {
        if (!accepting_.load()) {
            return makeReadyFuture<JobResult>(
                JobResult(false, Job())
            );
        }

        shared_ptr<promise<JobResult>> promise(new std::promise<JobResult>());

        future<JobResult> future = promise->get_future();

        mailbox_.push(Command::makeRequest(group, promise));

        return future;
    }

    int queueSize() const {
        return centralSize_.load();
    }

private:
    void run() {
        while (true) {
            Command command = mailbox_.waitPop();
            handleCommand(command);

            Command next;

            while (mailbox_.tryPop(next)) {
                handleCommand(next);
            }

            pump();

            if (stopping_) {
                cancelQueuedMailboxCommands();
                cancelPendingCommands();

                centralBuffer_.clear();
                centralSize_.store(0);

                output_.print("Dispatcher thread stopped.");
                return;
            }
        }
    }

    void handleCommand(const Command& command) {
        if (command.type == CommandType::Stop) {
            stopping_ = true;
            accepting_.store(false);
            return;
        }

        if (command.type == CommandType::Produce) {
            if (stopping_) {
                command.producePromise->set_value(false);
                return;
            }

            if (static_cast<int>(centralBuffer_.size()) < capacity_) {
                centralBuffer_.push_back(command.job);
                centralSize_.store(static_cast<int>(centralBuffer_.size()));

                command.producePromise->set_value(true);
            }
            else {
                pendingProduce_.push_back(command);
            }

            return;
        }

        if (command.type == CommandType::Request) {
            if (stopping_) {
                command.requestPromise->set_value(JobResult(false, Job()));

                return;
            }

            deque<Job>::iterator it = findBestJobForGroup(command.group);

            if (it != centralBuffer_.end()) {
                Job selected = *it;

                centralBuffer_.erase(it);
                centralSize_.store(static_cast<int>(centralBuffer_.size()));

                command.requestPromise->set_value(JobResult(true, selected));
            }
            else {
                pendingWork_[command.group].push_back(command);
            }
        }
    }

    void pump() {
        bool progress = true;

        while (progress && !stopping_) {
            progress = false;

            for (int group = 0; group < static_cast<int>(pendingWork_.size()); ++group) {
                while (!pendingWork_[group].empty()) {
                    deque<Job>::iterator it = findBestJobForGroup(group);

                    if (it == centralBuffer_.end()) {
                        break;
                    }

                    Job selected = *it;

                    centralBuffer_.erase(it);
                    centralSize_.store(static_cast<int>(centralBuffer_.size()));

                    Command request = pendingWork_[group].front();
                    pendingWork_[group].pop_front();

                    request.requestPromise->set_value(JobResult(true, selected));

                    progress = true;
                }
            }

            while (!pendingProduce_.empty() && static_cast<int>(centralBuffer_.size()) < capacity_) {
                Command produce = pendingProduce_.front();
                pendingProduce_.pop_front();

                centralBuffer_.push_back(produce.job);
                centralSize_.store(static_cast<int>(centralBuffer_.size()));

                produce.producePromise->set_value(true);

                progress = true;
            }
        }
    }

    deque<Job>::iterator findBestJobForGroup(int group) {
        deque<Job>::iterator best = centralBuffer_.end();

        for (deque<Job>::iterator it = centralBuffer_.begin(); it != centralBuffer_.end(); ++it) {
            if (it->group != group) {
                continue;
            }

            if (best == centralBuffer_.end() || it->priority > best->priority) {
                best = it;
            }
        }

        return best;
    }

    void cancelQueuedMailboxCommands() {
        Command command;

        while (mailbox_.tryPop(command)) {
            if (command.type == CommandType::Produce) {
                command.producePromise->set_value(false);
            }
            else if (command.type == CommandType::Request) {
                command.requestPromise->set_value(JobResult(false, Job()));
            }
        }
    }

    void cancelPendingCommands() {
        while (!pendingProduce_.empty()) {
            Command produce = pendingProduce_.front();
            pendingProduce_.pop_front();

            produce.producePromise->set_value(false);
        }

        for (size_t i = 0; i < pendingWork_.size(); ++i) {
            while (!pendingWork_[i].empty()) {
                Command request = pendingWork_[i].front();
                pendingWork_[i].pop_front();

                request.requestPromise->set_value(JobResult(false, Job()));
            }
        }
    }

private:
    int capacity_;

    CommandMailbox mailbox_;
    thread thread_;

    atomic<bool> accepting_{ true };
    bool stopping_ = false;

    deque<Job> centralBuffer_;

    deque<Command> pendingProduce_;
    vector<deque<Command> > pendingWork_;

    atomic<int> centralSize_{ 0 };

    SafeCout& output_;
};

class StoppableSemaphore {
public:
    explicit StoppableSemaphore(int count) : count_(count), stopped_(false) {}

    bool acquire() {
        unique_lock<mutex> lock(mutex_);

        cv_.wait(lock, [this] { return stopped_ || count_ > 0; });

        if (stopped_) {
            return false;
        }

        --count_;

        return true;
    }

    void release() {
        {
            lock_guard<mutex> lock(mutex_);
            ++count_;
        }

        cv_.notify_one();
    }

    void shutdown() {
        {
            lock_guard<mutex> lock(mutex_);
            stopped_ = true;
        }

        cv_.notify_all();
    }

private:
    mutex mutex_;
    condition_variable cv_;

    int count_;
    bool stopped_;
};

struct DeviceSnapshot {
    int group;
    int device;
    bool busy;
    int priority;
    int remainingMs;

    DeviceSnapshot() : group(0), device(0), busy(false), priority(0), remainingMs(0) {}
};

class EquipmentGroup {
private:
    class DeviceWorker {
    public:
        DeviceWorker(EquipmentGroup& owner, int deviceIndex) : owner_(owner), deviceIndex_(deviceIndex), hasAssignedJob_(false) {}

        void start() {
            thread_ = thread(&DeviceWorker::run, this);
        }

        void assign(const Job& job) {
            {
                lock_guard<mutex> lock(mutex_);
                assignedJob_ = job;
                hasAssignedJob_ = true;
            }

            cv_.notify_one();
        }

        void requestStop() {
            stopRequested_.store(true);
            cv_.notify_one();
        }

        void join() {
            if (thread_.joinable()) {
                thread_.join();
            }
        }

        DeviceSnapshot snapshot() const {
            DeviceSnapshot snapshot;

            snapshot.group = owner_.groupIndex_;
            snapshot.device = deviceIndex_;
            snapshot.busy = busy_.load();
            snapshot.priority = priority_.load();

            if (snapshot.busy) {
                long long remaining = max(0, finishAtMs_.load() - nowMs());

                snapshot.remainingMs = static_cast<int>(remaining);
            }
            else {
                snapshot.remainingMs = 0;
            }

            return snapshot;
        }

    private:
        void run() {
            random_device randomDevice;

            mt19937 randomEngine(randomDevice());

            uniform_int_distribution<int> processingTimeMs(2500, 7000);

            while (true) {
                Job currentJob;

                {
                    unique_lock<mutex> lock(mutex_);

                    cv_.wait(lock, [this] { return stopRequested_.load() || hasAssignedJob_; });

                    if (stopRequested_.load() && !hasAssignedJob_) {
                        break;
                    }

                    currentJob = assignedJob_;
                    hasAssignedJob_ = false;
                }

                int totalMs = processingTimeMs(randomEngine);
                long long finishAt = nowMs() + totalMs;

                owner_.activeCount_.fetch_add(1);

                finishAtMs_.store(finishAt);
                busy_.store(true);
                priority_.store(currentJob.priority);

                while (true) {
                    long long remaining = finishAt - nowMs();

                    if (remaining <= 0) {
                        break;
                    }

                    this_thread::sleep_for(chrono::milliseconds(static_cast<int>(min<long long>(200, remaining))));
                }

                busy_.store(false);
                priority_.store(0);
                finishAtMs_.store(0);

                owner_.activeCount_.fetch_sub(1);

                owner_.releaseDeviceSlot();
                if (!stopRequested_.load()) {
                    owner_.markDeviceIdle(deviceIndex_);
                }
            }

            ostringstream message;

            message << "Device thread stopped: group " << owner_.groupIndex_ + 1 << ", device " << deviceIndex_ + 1 << ".";
            owner_.output_.print(message.str());
        }

    private:
        EquipmentGroup& owner_;
        int deviceIndex_;

        thread thread_;

        mutable mutex mutex_;
        condition_variable cv_;

        Job assignedJob_;
        bool hasAssignedJob_;

        atomic<bool> stopRequested_{ false };

        atomic<bool> busy_{ false };
        atomic<int> priority_{ 0 };
        atomic<long long> finishAtMs_{ 0 };
    };

public:
    EquipmentGroup(int groupIndex, int deviceCount, Dispatcher& dispatcher, SafeCout& output) : groupIndex_(groupIndex), deviceCount_(deviceCount), maxActive_(deviceCount * 80 / 100), dispatcher_(dispatcher), semaphore_(maxActive_), output_(output) {
        for (int i = 0; i < deviceCount_; ++i) {
            devices_.push_back(unique_ptr<DeviceWorker>(new DeviceWorker(*this, i)));

            idleDevices_.push_back(i);
        }
    }

    void start() {
        for (size_t i = 0; i < devices_.size(); ++i) {
            devices_[i]->start();
        }

        managerThread_ = thread(&EquipmentGroup::managerLoop, this);
    }

    void requestControllerStop() {
        controllerRunning_.store(false);

        semaphore_.shutdown();

        idleCv_.notify_all();
    }

    void requestDevicesStop() {
        for (size_t i = 0; i < devices_.size(); ++i) {
            devices_[i]->requestStop();
        }
    }

    void joinController() {
        if (managerThread_.joinable()) {
            managerThread_.join();
        }
    }

    void joinDevices() {
        for (size_t i = 0; i < devices_.size(); ++i) {
            devices_[i]->join();
        }
    }

    int groupIndex() const {
        return groupIndex_;
    }

    int activeCount() const {
        return activeCount_.load();
    }

    int maxActive() const {
        return maxActive_;
    }

    vector<DeviceSnapshot> snapshots() const {
        vector<DeviceSnapshot> result;
        result.reserve(devices_.size());

        for (size_t i = 0; i < devices_.size(); ++i) {
            result.push_back(devices_[i]->snapshot());
        }

        return result;
    }

private:
    void managerLoop() {
        while (controllerRunning_.load()) {
            int deviceIndex = -1;

            if (!waitIdleDevice(deviceIndex)) {
                break;
            }

            if (!semaphore_.acquire()) {
                markDeviceIdle(deviceIndex);
                break;
            }

            if (!controllerRunning_.load()) {
                semaphore_.release();
                markDeviceIdle(deviceIndex);
                break;
            }

            future<JobResult> future = dispatcher_.requestJob(groupIndex_);

            JobResult result = future.get();

            if (!result.hasJob || !controllerRunning_.load()) {
                semaphore_.release();
                markDeviceIdle(deviceIndex);
                break;
            }

            devices_[deviceIndex]->assign(result.job);
        }

        ostringstream message;

        message << "Group manager thread stopped: group " << groupIndex_ + 1 << ".";

        output_.print(message.str());
    }

    bool waitIdleDevice(int& deviceIndex) {
        unique_lock<mutex> lock(idleMutex_);

        idleCv_.wait(lock, [this] { return !controllerRunning_.load() || !idleDevices_.empty(); });

        if (!controllerRunning_.load()) {
            return false;
        }

        deviceIndex = idleDevices_.front();
        idleDevices_.pop_front();

        return true;
    }

    void markDeviceIdle(int deviceIndex) {
        {
            lock_guard<mutex> lock(idleMutex_);
            idleDevices_.push_back(deviceIndex);
        }

        idleCv_.notify_one();
    }

    void releaseDeviceSlot() {
        semaphore_.release();
    }

private:
    int groupIndex_;
    int deviceCount_;
    int maxActive_;

    Dispatcher& dispatcher_;
    StoppableSemaphore semaphore_;
    SafeCout& output_;

    vector<unique_ptr<DeviceWorker>> devices_;

    deque<int> idleDevices_;
    mutex idleMutex_;
    condition_variable idleCv_;

    thread managerThread_;

    atomic<bool> controllerRunning_{ true };
    atomic<int> activeCount_{ 0 };

    friend class DeviceWorker;
};

void generatorLoop(Dispatcher& dispatcher, int groupCount, atomic<bool>& running, SafeCout& output) {
    random_device randomDevice;
    mt19937 randomEngine(randomDevice());

    uniform_int_distribution<int> groupDistribution(0, groupCount - 1);
    uniform_int_distribution<int> priorityDistribution(1, 3);
    uniform_int_distribution<int> pauseDistributionMs(150, 800);

    int nextJobId = 1;

    while (running.load() && !g_stopRequested.load()) {
        int pause = pauseDistributionMs(randomEngine);
        int slept = 0;

        while (slept < pause && running.load() && !g_stopRequested.load()) {
            this_thread::sleep_for(50ms);
            slept += 50;
        }

        if (!running.load() || g_stopRequested.load()) {
            break;
        }

        Job job;

        job.id = nextJobId++;
        job.group = groupDistribution(randomEngine);
        job.priority = priorityDistribution(randomEngine);

        future<bool> accepted = dispatcher.submitJob(job);

        if (!accepted.get()) {
            break;
        }
    }

    output.print("Generator thread stopped.");
}

void statusPrinterLoop(Dispatcher& dispatcher, const vector<unique_ptr<EquipmentGroup>>& groups, atomic<bool>& running, SafeCout& output) {
    while (running.load()) {
        int slept = 0;

        while (slept < 1000 && running.load()) {
            this_thread::sleep_for(100ms);
            slept += 100;
        }

        if (!running.load()) {
            break;
        }

        ostringstream text;

        text << endl << "================ SYSTEM STATE ================" << endl;
        text << "Central buffer size: " << dispatcher.queueSize() << endl;

        for (size_t i = 0; i < groups.size(); ++i) {
            const EquipmentGroup& group = *groups[i];

            text << "Group " << group.groupIndex() + 1 << ": active devices " << group.activeCount() << "/" << group.maxActive() << endl;

            vector<DeviceSnapshot> snapshots = group.snapshots();

            for (size_t j = 0; j < snapshots.size(); ++j) {
                const DeviceSnapshot& device = snapshots[j];

                text << "  group " << device.group + 1 << ", device " << setw(2) << device.device + 1 << " | state: " << (device.busy ? "busy" : "free");

                if (device.busy) {
                    text << " | priority: " << device.priority << " | remaining: " << setw(4) << (device.remainingMs + 999) / 1000 << " s";
                }
                else {
                    text << " | priority: - | remaining: -";
                }

                text << endl;
            }
        }

        text << "==============================================";

        output.print(text.str());
    }

    output.print("Status printer thread stopped.");
}

int main() {
#ifdef _WIN32
    SetConsoleCtrlHandler(consoleCtrlHandler, TRUE);
#else
    signal(SIGINT, signalHandler);
#endif

    SafeCout output;

    int capacity = 0;
    int groupCount = 0;
    int devicesPerGroup = 0;

    cout << "Central buffer capacity: ";
    cin >> capacity;

    cout << "Number of equipment groups n, n > 2: ";
    cin >> groupCount;

    cout << "Devices per group m, m > 3: ";
    cin >> devicesPerGroup;

    if (capacity <= 0 || groupCount <= 2 || devicesPerGroup <= 3) {
        cout << "Invalid input: capacity > 0, n > 2, m > 3 are required." << endl;

        return 1;
    }

    Dispatcher dispatcher(capacity, groupCount, output);
    dispatcher.start();

    vector<unique_ptr<EquipmentGroup>> groups;
    groups.reserve(groupCount);

    for (int i = 0; i < groupCount; ++i) {
        groups.push_back(unique_ptr<EquipmentGroup>(new EquipmentGroup(i, devicesPerGroup, dispatcher, output)));
    }

    for (int i = 0; i < groupCount; ++i) {
        groups[i]->start();
    }

    atomic<bool> generatorRunning(true);
    atomic<bool> printerRunning(true);

    thread generatorThread(generatorLoop, ref(dispatcher), groupCount, ref(generatorRunning), ref(output));
    thread printerThread(statusPrinterLoop, ref(dispatcher), cref(groups), ref(printerRunning),ref(output));

    output.print("Simulation is running. Press Ctrl+C to stop.");

    while (!g_stopRequested.load()) {
        this_thread::sleep_for(100ms);
    }

    output.print("Ctrl+C received. Stopping simulation...");

    generatorRunning.store(false);

    dispatcher.stop();

    for (int i = 0; i < groupCount; ++i) {
        groups[i]->requestControllerStop();
    }

    for (int i = 0; i < groupCount; ++i) {
        groups[i]->requestDevicesStop();
    }

    if (generatorThread.joinable()) {
        generatorThread.join();
    }

    dispatcher.join();

    for (int i = 0; i < groupCount; ++i) {
        groups[i]->joinController();
    }

    for (int i = 0; i < groupCount; ++i) {
        groups[i]->joinDevices();
    }

    printerRunning.store(false);

    if (printerThread.joinable()) {
        printerThread.join();
    }

    output.print("Main thread finished.");
}

#pragma once

#if defined(__linux__)

#  include <array>
#  include <cerrno>
#  include <cstddef>
#  include <cstdint>
#  include <cstring>
#  include <expected>
#  include <optional>
#  include <span>
#  include <string>
#  include <string_view>
#  include <system_error>
#  include <utility>
#  include <vector>

#  include <fcntl.h>
#  include <spawn.h>
#  include <sys/syscall.h>
#  include <sys/types.h>
#  include <sys/wait.h>
#  include <unistd.h>

#  include <muxio/api/runtime.hpp>
#  include <muxio/core/error.hpp>
#  include <muxio/coro/task.hpp>
#  include <muxio/io/fd.hpp>
#  include <muxio/runtime/blocking_pool.hpp>

extern char** environ;

namespace muxio::process {

enum class Stdio {
    inherit,
    piped,
    null,
};

namespace detail {

[[nodiscard]] inline auto exit_status(int status) noexcept -> int {
    if (WIFEXITED(status)) {
        return WEXITSTATUS(status);
    }
    if (WIFSIGNALED(status)) {
        return 128 + WTERMSIG(status);
    }
    return status;
}

[[nodiscard]] inline auto pidfd_open(pid_t pid) noexcept -> int {
#  if defined(SYS_pidfd_open)
    int fd;
    do {
        fd = static_cast<int>(::syscall(SYS_pidfd_open, pid, 0));
    } while (fd < 0 && errno == EINTR);
    if (fd >= 0) {
        (void)::fcntl(fd, F_SETFD, FD_CLOEXEC);
    }
    return fd;
#  else
    (void)pid;
    return -1;
#  endif
}

struct Pipe {
    int read_end = -1;
    int write_end = -1;
};

[[nodiscard]] inline auto make_pipe() noexcept -> expected<Pipe, error_code> {
    int fds[2] = {-1, -1};
    if (::pipe2(fds, O_CLOEXEC) != 0) {
        return fail(error_code{errno, std::generic_category()});
    }
    return Pipe{fds[0], fds[1]};
}

inline void close_fd(int& fd) noexcept {
    if (fd >= 0) {
        ::close(fd);
        fd = -1;
    }
}

inline void set_nonblocking(int fd) noexcept {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags >= 0) {
        (void)::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }
}

} // namespace detail

class Child {
public:
    Child() noexcept = default;

    Child(pid_t pid, io::Fd pidfd, std::optional<io::Fd> stdin_pipe,
          std::optional<io::Fd> stdout_pipe, std::optional<io::Fd> stderr_pipe) noexcept
        : pid_(pid),
          pidfd_(std::move(pidfd)),
          stdin_(std::move(stdin_pipe)),
          stdout_(std::move(stdout_pipe)),
          stderr_(std::move(stderr_pipe)) {}

    // Child owns the pid by value; the implicit move would copy the integer
    // and leave the source looking valid, so both objects could waitpid() the
    // same child. Move must transfer and invalidate the source.
    Child(Child&& other) noexcept
        : pid_(std::exchange(other.pid_, -1)),
          pidfd_(std::move(other.pidfd_)),
          stdin_(std::move(other.stdin_)),
          stdout_(std::move(other.stdout_)),
          stderr_(std::move(other.stderr_)) {}

    Child& operator=(Child&& other) noexcept {
        if (this != &other) {
            reap_opportunistic();
            pid_ = std::exchange(other.pid_, -1);
            pidfd_ = std::move(other.pidfd_);
            stdin_ = std::move(other.stdin_);
            stdout_ = std::move(other.stdout_);
            stderr_ = std::move(other.stderr_);
        }
        return *this;
    }
    Child(const Child&) = delete;
    Child& operator=(const Child&) = delete;

    ~Child() { reap_opportunistic(); }

    [[nodiscard]] bool valid() const noexcept { return pid_ > 0; }
    [[nodiscard]] pid_t id() const noexcept { return pid_; }
    [[nodiscard]] bool waited() const noexcept { return pid_ <= 0; }

    [[nodiscard]] bool has_stdin() const noexcept { return stdin_.has_value(); }
    [[nodiscard]] bool has_stdout() const noexcept { return stdout_.has_value(); }
    [[nodiscard]] bool has_stderr() const noexcept { return stderr_.has_value(); }

    [[nodiscard]] io::Fd* stdin_pipe() noexcept { return stdin_ ? &*stdin_ : nullptr; }
    [[nodiscard]] io::Fd* stdout_pipe() noexcept { return stdout_ ? &*stdout_ : nullptr; }
    [[nodiscard]] io::Fd* stderr_pipe() noexcept { return stderr_ ? &*stderr_ : nullptr; }

    [[nodiscard]] auto wait() -> task<expected<int, error_code>> {
        using result_type = expected<int, error_code>;
        if (pid_ <= 0) {
            co_return result_type{fail(std::errc::no_child_process)};
        }
        if (pidfd_.valid()) {
            while (true) {
                auto readable = co_await pidfd_.readable();
                if (!readable) {
                    co_return result_type{fail(readable.error())};
                }
                // A readable pidfd means the child has exited; waitpid cannot
                // block here and reaps the zombie before the loop returns.
                int status = 0;
                pid_t reaped;
                do {
                    reaped = ::waitpid(pid_, &status, 0);
                } while (reaped < 0 && errno == EINTR);
                if (reaped == pid_) {
                    pid_ = -1;
                    pidfd_.reset();
                    co_return result_type{detail::exit_status(status)};
                }
                if (errno == ECHILD) {
                    pid_ = -1;
                    pidfd_.reset();
                    co_return result_type{fail(std::errc::no_child_process)};
                }
                co_return result_type{
                    fail(error_code{errno, std::generic_category()})};
            }
        }
        const pid_t pid = pid_;
        auto handle = spawn_blocking([pid] {
            int status = 0;
            pid_t reaped;
            do {
                reaped = ::waitpid(pid, &status, 0);
            } while (reaped < 0 && errno == EINTR);
            if (reaped < 0) {
                return expected<int, error_code>{
                    fail(error_code{errno, std::generic_category()})};
            }
            return expected<int, error_code>{detail::exit_status(status)};
        });
        auto result = co_await std::move(handle);
        if (!result) {
            co_return result_type{fail(result.error())};
        }
        pid_ = -1;
        pidfd_.reset();
        co_return std::move(result);
    }

    /// Non-blocking reap. Returns nullopt while the child is running.
    [[nodiscard]] auto try_wait() -> expected<std::optional<int>, error_code> {
        if (pid_ <= 0) {
            return fail(std::errc::no_child_process);
        }
        int status = 0;
        const pid_t reaped = ::waitpid(pid_, &status, WNOHANG);
        if (reaped == 0) {
            return std::optional<int>{};
        }
        if (reaped < 0) {
            return fail(error_code{errno, std::generic_category()});
        }
        pid_ = -1;
        pidfd_.reset();
        return std::optional<int>{detail::exit_status(status)};
    }

    [[nodiscard]] auto kill(int signum = SIGTERM) noexcept -> status<error_code> {
        if (pid_ <= 0) {
            return fail(std::errc::no_such_process);
        }
        if (pidfd_.valid()) {
#  if defined(SYS_pidfd_send_signal)
            if (::syscall(SYS_pidfd_send_signal, pidfd_.native_handle(), signum,
                          nullptr, 0) == 0) {
                return {};
            }
            if (errno != ENOSYS) {
                return fail(error_code{errno, std::generic_category()});
            }
#  endif
        }
        return ::kill(pid_, signum) == 0
                   ? status<error_code>{}
                   : fail(error_code{errno, std::generic_category()});
    }

    /// Kill and synchronously reap. Intended for scope cleanup when an
    /// operation is abandoned before wait() (for example process::output()
    /// cancelled by a timeout). This blocks until the child exits; call it only
    /// from teardown code that must not leave a running child behind.
    void terminate(int signum = SIGKILL) noexcept {
        if (pid_ <= 0) {
            return;
        }
        (void)kill(signum);
        int status = 0;
        pid_t reaped;
        do {
            reaped = ::waitpid(pid_, &status, 0);
        } while (reaped < 0 && errno == EINTR);
        pid_ = -1;
        pidfd_.reset();
    }

    void close_stdin() noexcept { stdin_.reset(); }
    void close_stdout() noexcept { stdout_.reset(); }
    void close_stderr() noexcept { stderr_.reset(); }

private:
    void reap_opportunistic() noexcept {
        if (pid_ > 0) {
            // A still-running child is deliberately left to its parent process
            // (the caller must wait() to avoid a zombie).
            (void)::waitpid(pid_, nullptr, WNOHANG);
            pid_ = -1;
            pidfd_.reset();
        }
    }

    pid_t pid_ = -1;
    io::Fd pidfd_{};
    std::optional<io::Fd> stdin_{};
    std::optional<io::Fd> stdout_{};
    std::optional<io::Fd> stderr_{};
};

namespace detail {

/// Scope guard for helper coroutines: an operation cancelled between spawn and
/// wait must not leave a running child (and its pipe readers) behind.
class ChildTerminator {
public:
    explicit ChildTerminator(Child& child) noexcept : child_(&child) {}
    ChildTerminator(const ChildTerminator&) = delete;
    ChildTerminator& operator=(const ChildTerminator&) = delete;
    ~ChildTerminator() {
        if (child_ != nullptr) {
            child_->terminate();
        }
    }

private:
    Child* child_;
};

} // namespace detail

class Command {
public:
    explicit Command(std::string program) : program_(std::move(program)) {}

    Command& arg(std::string_view value) {
        args_.emplace_back(value);
        return *this;
    }

    Command& args(std::initializer_list<std::string_view> values) {
        for (const std::string_view value : values) {
            args_.emplace_back(value);
        }
        return *this;
    }

    Command& env(std::string_view key, std::string_view value) {
        env_.emplace_back(std::string{key}, std::string{value});
        return *this;
    }

    Command& current_dir(std::string_view path) {
        current_dir_.emplace(path);
        return *this;
    }

    Command& stdin(Stdio mode) noexcept {
        stdin_mode_ = mode;
        return *this;
    }
    Command& stdout(Stdio mode) noexcept {
        stdout_mode_ = mode;
        return *this;
    }
    Command& stderr(Stdio mode) noexcept {
        stderr_mode_ = mode;
        return *this;
    }

    [[nodiscard]] auto spawn() const -> expected<Child, error_code> {
        std::vector<std::string> argv_storage;
        argv_storage.reserve(args_.size() + 1);
        argv_storage.push_back(program_);
        argv_storage.insert(argv_storage.end(), args_.begin(), args_.end());
        std::vector<char*> argv;
        argv.reserve(argv_storage.size() + 1);
        for (std::string& value : argv_storage) {
            argv.push_back(value.data());
        }
        argv.push_back(nullptr);

        std::vector<std::string> env_storage;
        if (env_.empty()) {
            for (char** entry = environ; entry != nullptr && *entry != nullptr; ++entry) {
                env_storage.emplace_back(*entry);
            }
        } else {
            for (char** entry = environ; entry != nullptr && *entry != nullptr; ++entry) {
                env_storage.emplace_back(*entry);
            }
            for (const auto& [key, value] : env_) {
                const std::string prefix = key + "=";
                bool replaced = false;
                for (std::string& existing : env_storage) {
                    if (existing.size() >= prefix.size() &&
                        existing.compare(0, prefix.size(), prefix) == 0) {
                        existing = prefix + value;
                        replaced = true;
                        break;
                    }
                }
                if (!replaced) {
                    env_storage.push_back(prefix + value);
                }
            }
        }
        std::vector<char*> envp;
        envp.reserve(env_storage.size() + 1);
        for (std::string& value : env_storage) {
            envp.push_back(value.data());
        }
        envp.push_back(nullptr);

        posix_spawn_file_actions_t actions;
        if (::posix_spawn_file_actions_init(&actions) != 0) {
            return fail(std::errc::not_enough_memory);
        }
        struct ActionsGuard {
            posix_spawn_file_actions_t* actions;
            ~ActionsGuard() { ::posix_spawn_file_actions_destroy(actions); }
        } guard{&actions};

        struct ChildFds {
            int stdin_read = -1;
            int stdout_write = -1;
            int stderr_write = -1;
            int null_fd = -1;
        } child;

        struct ParentFds {
            int stdin_write = -1;
            int stdout_read = -1;
            int stderr_read = -1;
        } parent;

        auto cleanup = [&]() noexcept {
            detail::close_fd(child.stdin_read);
            detail::close_fd(child.stdout_write);
            detail::close_fd(child.stderr_write);
            detail::close_fd(child.null_fd);
            detail::close_fd(parent.stdin_write);
            detail::close_fd(parent.stdout_read);
            detail::close_fd(parent.stderr_read);
        };

        if (stdin_mode_ == Stdio::piped) {
            auto pipe = detail::make_pipe();
            if (!pipe) {
                cleanup();
                return fail(pipe.error());
            }
            child.stdin_read = pipe->read_end;
            parent.stdin_write = pipe->write_end;
        }
        if (stdout_mode_ == Stdio::piped) {
            auto pipe = detail::make_pipe();
            if (!pipe) {
                cleanup();
                return fail(pipe.error());
            }
            child.stdout_write = pipe->write_end;
            parent.stdout_read = pipe->read_end;
        }
        if (stderr_mode_ == Stdio::piped) {
            auto pipe = detail::make_pipe();
            if (!pipe) {
                cleanup();
                return fail(pipe.error());
            }
            child.stderr_write = pipe->write_end;
            parent.stderr_read = pipe->read_end;
        }
        if (stdin_mode_ == Stdio::null || stdout_mode_ == Stdio::null ||
            stderr_mode_ == Stdio::null) {
            child.null_fd = ::open("/dev/null", O_RDWR | O_CLOEXEC);
            if (child.null_fd < 0) {
                cleanup();
                return fail(error_code{errno, std::generic_category()});
            }
        }

        auto add_dup = [&](int fd, int target) -> bool {
            return fd < 0 || ::posix_spawn_file_actions_adddup2(&actions, fd, target) == 0;
        };
        if (!add_dup(stdin_mode_ == Stdio::null ? child.null_fd : child.stdin_read, 0) ||
            !add_dup(stdout_mode_ == Stdio::null ? child.null_fd : child.stdout_write, 1) ||
            !add_dup(stderr_mode_ == Stdio::null ? child.null_fd : child.stderr_write, 2)) {
            cleanup();
            return fail(std::errc::not_enough_memory);
        }
        // Every pipe descriptor is O_CLOEXEC. dup2 clears the flag on the
        // target stdio descriptor, so no explicit close actions are needed and
        // a pipe allocated as fd 0/1/2 can never close the child's stdio.
#  if defined(__GLIBC__)
        if (current_dir_.has_value()) {
            if (::posix_spawn_file_actions_addchdir_np(&actions,
                                                       current_dir_->c_str()) != 0) {
                cleanup();
                return fail(std::errc::invalid_argument);
            }
        }
#  else
        // Do not silently ignore a requested working directory on platforms
        // whose spawn API cannot express it.
        if (current_dir_.has_value()) {
            cleanup();
            return fail(std::errc::operation_not_supported);
        }
#  endif

        pid_t pid = -1;
        const int spawned = ::posix_spawnp(&pid, program_.c_str(), &actions, nullptr,
                                           argv.data(), envp.data());
        if (spawned != 0) {
            cleanup();
            return fail(error_code{spawned, std::generic_category()});
        }

        std::optional<io::Fd> stdin_pipe;
        std::optional<io::Fd> stdout_pipe;
        std::optional<io::Fd> stderr_pipe;
        if (parent.stdin_write >= 0) {
            detail::set_nonblocking(parent.stdin_write);
            stdin_pipe.emplace(parent.stdin_write);
            parent.stdin_write = -1;
        }
        if (parent.stdout_read >= 0) {
            detail::set_nonblocking(parent.stdout_read);
            stdout_pipe.emplace(parent.stdout_read);
            parent.stdout_read = -1;
        }
        if (parent.stderr_read >= 0) {
            detail::set_nonblocking(parent.stderr_read);
            stderr_pipe.emplace(parent.stderr_read);
            parent.stderr_read = -1;
        }
        cleanup();

        io::Fd pidfd{};
        const int native_pidfd = detail::pidfd_open(pid);
        if (native_pidfd >= 0) {
            pidfd = io::Fd{native_pidfd};
        }
        return Child{pid, std::move(pidfd), std::move(stdin_pipe),
                     std::move(stdout_pipe), std::move(stderr_pipe)};
    }

private:
    std::string program_;
    std::vector<std::string> args_;
    std::vector<std::pair<std::string, std::string>> env_;
    std::optional<std::string> current_dir_;
    Stdio stdin_mode_ = Stdio::inherit;
    Stdio stdout_mode_ = Stdio::inherit;
    Stdio stderr_mode_ = Stdio::inherit;
};

struct Output {
    int status = 0;
    std::string out;
    std::string err;
};

namespace detail {

inline auto read_all(io::Fd fd) -> task<expected<std::string, error_code>> {
    using result_type = expected<std::string, error_code>;
    std::string contents;
    std::array<char, 16 * 1024> buffer{};
    while (true) {
        auto n = co_await fd.read(buffer.data(), buffer.size());
        if (!n) {
            co_return result_type{fail(n.error())};
        }
        if (*n == 0) {
            break;
        }
        contents.append(buffer.data(), *n);
    }
    co_return result_type{std::move(contents)};
}

} // namespace detail

[[nodiscard]] inline auto output(Command command)
    -> task<expected<Output, error_code>> {

    command.stdout(Stdio::piped).stderr(Stdio::piped).stdin(Stdio::null);
    auto spawned = command.spawn();
    if (!spawned) {
        co_return fail(spawned.error());
    }
    Child child = std::move(*spawned);
    detail::ChildTerminator terminator{child};
    auto out_fd = child.stdout_pipe();
    auto err_fd = child.stderr_pipe();
    if (out_fd == nullptr || err_fd == nullptr) {
        co_return fail(std::errc::bad_file_descriptor);
    }
    auto out_task = spawn(detail::read_all(std::move(*out_fd)));
    child.close_stdout();
    if (!out_task) co_return fail(out_task.error());
    auto err_task = spawn(detail::read_all(std::move(*err_fd)));
    child.close_stderr();
    if (!err_task) {
        out_task->cancel();
        (void)co_await std::move(*out_task);
        co_return fail(err_task.error());
    }

    auto status = co_await child.wait();
    if (!status) {
        out_task->cancel();
        err_task->cancel();
        (void)co_await std::move(*out_task);
        (void)co_await std::move(*err_task);
        co_return fail(status.error());
    }
    auto out = co_await std::move(*out_task);
    if (!out) {
        err_task->cancel();
        (void)co_await std::move(*err_task);
        co_return fail(out.error());
    }
    auto err = co_await std::move(*err_task);
    if (!err) {
        co_return fail(err.error());
    }
    co_return Output{.status = *status, .out = std::move(*out), .err = std::move(*err)};
}

[[nodiscard]] inline auto status(Command command) -> task<expected<int, error_code>> {
    command.stdin(Stdio::null).stdout(Stdio::null).stderr(Stdio::null);
    auto spawned = command.spawn();
    if (!spawned) {
        co_return fail(spawned.error());
    }
    Child child = std::move(*spawned);
    detail::ChildTerminator terminator{child};
    co_return co_await child.wait();
}

} // namespace muxio::process

#endif

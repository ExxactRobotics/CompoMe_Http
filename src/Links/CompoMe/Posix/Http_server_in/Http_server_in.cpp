#include "Links/CompoMe/Posix/Http_server_in/Http_server_in.hpp"
#include "CompoMe/Log.hpp"
#include "CompoMe/Tools/Http/Call.hpp"
#include "Interfaces/Interface.hpp"
#include "Links/atomizes.hpp"
#include <algorithm>
#include <arpa/inet.h>
#include <cctype>
#include <errno.h>
#include <netinet/in.h>
#include <stdlib.h>
#include <string.h>
#include <sys/poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

namespace CompoMe {

namespace Posix {

namespace {
constexpr const char *HEADER_END = "\r\n\r\n";
constexpr std::size_t HEADER_END_SIZE = 4; // size of HEADER_END, in bytes
constexpr const char *CONTENT_LENGTH_KEY = "\r\ncontent-length:";
constexpr int DECIMAL_BASE = 10;
constexpr int HTTP_PAYLOAD_TOO_LARGE = 413;

/**
 * Return the size of the first complete HTTP request of p_pending, or 0 while
 * the headers or the Content-Length bytes of body are not all received.
 *
 * TCP is a byte stream: one recv() may hold part of a request (e.g. headers
 * only, the body comes in the next recv()) or several requests. An HTTP
 * request is made of:
 *
 *   POST /Interfaces/CAN HTTP/1.1\r\n   <- request line
 *   Host: 172.17.0.2:8888\r\n           <- headers, one per line
 *   Content-Length: 8\r\n
 *   \r\n                                <- empty line: end of the headers
 *   status()                            <- body, Content-Length bytes
 *
 * So a request is complete once the empty line is received, followed by
 * Content-Length bytes of body. Without Content-Length, the body is empty.
 */
std::size_t get_complete_request_size(const std::string &p_pending) {
  // Step 1: wait for the empty line that ends the headers. Before it, the
  // headers are incomplete, so Content-Length may not be received yet.
  const std::size_t l_header_end = p_pending.find(HEADER_END);
  if (l_header_end == std::string::npos) {
    return 0;
  }
  // The body starts right after the "\r\n\r\n"
  const std::size_t l_body_start = l_header_end + HEADER_END_SIZE;

  // Step 2: read the body size from the Content-Length header.
  // Header names are case-insensitive : "Content-Length" and
  // "content-length" are both valid, so search in a lowercase copy.
  std::string l_headers = p_pending.substr(0, l_header_end);
  std::transform(l_headers.begin(), l_headers.end(), l_headers.begin(),
                 [](unsigned char p_character) {
                   return static_cast<char>(std::tolower(p_character));
                 });

  // The key starts with "\r\n" so that it only matches a header name at the
  // start of a line, not the same text inside another header value
  std::size_t l_body_size = 0;
  const std::size_t l_key_pos = l_headers.find(CONTENT_LENGTH_KEY);
  if (l_key_pos != std::string::npos) {
    // Points just after "content-length:", e.g. on " 8\r\n..."; strtoul skips
    // the leading spaces and stops at the first non-digit ("\r")
    const char *l_value =
        l_headers.c_str() + l_key_pos + std::string(CONTENT_LENGTH_KEY).size();
    l_body_size = std::strtoul(l_value, nullptr, DECIMAL_BASE);
  }

  // Step 3: check that the whole body is received.
  // Bytes of body received = p_pending.size() - l_body_start (never negative,
  // l_body_start <= p_pending.size()). Comparing it to l_body_size avoids the
  // overflow of "l_body_start + l_body_size" on a huge Content-Length.
  if (p_pending.size() - l_body_start < l_body_size) {
    return 0;
  }
  // Bytes after this size belong to the next request of the same client
  return l_body_start + l_body_size;
}
} // namespace

Http_server_in::Http_server_in()
    : CompoMe::Link(), main(), many(), listening_socket(-1), fds(nullptr),
      i_fds(0), buff(nullptr) {
  this->main.set_link(*this);
  this->many.set_link(*this);
}

Http_server_in::~Http_server_in() { this->main_disconnect(); }

void Http_server_in::step() {
  Link::step();
  int ret = poll(fds, this->i_fds, 0);

  if (ret == 0) {
    // C_DEBUG("Timeout Poll() on socket");
    return;
  }

  if (ret == -1) {
    C_ERROR("Error in Poll() on socket");
    return;
  }

  // socket message
  // if it's the listening_socket manage the new connection
  if (this->fds[0].revents & POLLIN) {
    if (this->i_fds == this->get_max_client()) {
      auto socket_err = accept(this->fds[0].fd, nullptr, nullptr);
      write(socket_err, "!!!MAX!!! CONNECTION", 20);
      C_ERROR("!!!MAX!!! CONNECTION");
      close(socket_err);
    } else {
      fds[this->i_fds].fd = accept(this->fds[0].fd, nullptr, nullptr);
      fds[this->i_fds].events = POLLIN | POLLHUP | POLLERR | POLLRDHUP;
      fds[this->i_fds].revents = 0;

      fds[0].revents = fds[0].revents - POLLIN; // remove it
      this->i_fds++;
      C_INFO_TAG("http,server,recv", "new client");
    }
  }

  if (this->fds[0].revents & POLLHUP) {
    this->main_disconnect();
  }

  for (int i = 1; i < this->i_fds; i++) {

    if (this->fds[i].revents & POLLERR) {
      C_ERROR("Error in Poll()");
      continue;
    }

    if (fds[i].revents & POLLHUP || fds[i].revents & POLLRDHUP) {
      // close socket
      C_INFO("socket closed()");
      this->pending_requests.erase(this->fds[i].fd);
      close(this->fds[i].fd);
      this->fds[i].events = 0;
      this->fds[i].revents = 0;

      // swap it with the lastone
      this->fds[i].fd = this->fds[this->i_fds - 1].fd;
      this->fds[i].events = this->fds[this->i_fds - 1].events;
      this->fds[i].revents = this->fds[this->i_fds - 1].revents;

      this->i_fds--;
      i--;
      continue;
    }

    // Something to read
    if (this->fds[i].revents & POLLIN) {
      this->fds[i].revents -= POLLIN;

      ssize_t readden =
          recv(this->fds[i].fd, this->buff, this->get_max_request_size(), 0);

      if (readden == 0 || readden == -1) {
        C_ERROR("Wrong READ", i, readden, this->fds[i].revents);
        this->fds[i].revents += POLLHUP;
        i--;
        continue;
      }

      if (!this->handle_received(this->fds[i].fd, this->buff,
                                 static_cast<std::size_t>(readden))) {
        this->fds[i].revents += POLLHUP;
        i--;
        continue;
      }
    } else {
    }
  }
}

bool Http_server_in::handle_received(int p_client_fd, const char *p_data,
                                     std::size_t p_data_size) {
  // Add the new bytes after the ones kept from the previous recv() calls
  std::string &l_pending = this->pending_requests[p_client_fd];
  l_pending.append(p_data, p_data_size);

  // Process every complete request; an incomplete one stays in l_pending
  // until the next recv() brings the rest of it
  std::size_t l_request_size = get_complete_request_size(l_pending);
  while (l_request_size != 0) {
    std::string l_request = l_pending.substr(0, l_request_size);
    l_pending.erase(0, l_request_size);
    this->respond(p_client_fd, l_request);
    l_request_size = get_complete_request_size(l_pending);
  }

  // The incomplete request left must stay bounded, so that a client sending
  // a wrong Content-Length or no end of headers cannot fill the memory
  if (l_pending.size() <= this->get_max_request_size()) {
    return true;
  }

  C_ERROR_TAG("http,server,recv", "request too large: ", l_pending.size(),
              " bytes, max: ", this->get_max_request_size());
  atomizes::HTTPMessage l_response;
  l_response.SetStatusCode(HTTP_PAYLOAD_TOO_LARGE)
      .SetHeader("Content-Type", "text/plain")
      .SetHeader("Access-Control-Allow-Origin", "*")
      .SetMessageBody("Request too large");
  const std::string l_answer = l_response.ToString();
  if (send(p_client_fd, l_answer.c_str(), l_answer.length(), MSG_NOSIGNAL) ==
      -1) {
    C_ERROR_TAG("http,server,recv", "respond sending failled",
                strerror(errno));
  }
  return false;
}

void Http_server_in::respond(int p_client_fd, std::string &p_request) {
  // &p_request[0] is null-terminated, as c_str(), and not const as call() needs
  auto result = CompoMe::Tools::Http::call(
      this->get_main().get_interface(), this->get_many().get_interfaces_list(),
      &p_request[0]);

  int r = send(p_client_fd, result.second.c_str(), result.second.length(),
               MSG_NOSIGNAL);
  if (r == -1) {
    C_ERROR_TAG("http,server,recv", "respond sending failled",
                strerror(errno));
  }
}

void Http_server_in::main_connect() {
  Link::main_connect();
  this->listening_socket = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
  if (listening_socket == -1) {
    C_ERROR("socket() failed");
    return;
  }

  int enable = 1;
  setsockopt(this->listening_socket, SOL_SOCKET, SO_REUSEADDR, &enable,
             sizeof(int));
  struct sockaddr_in addr = {0};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(this->get_port());
  addr.sin_addr.s_addr = inet_addr(this->get_addr().str.c_str());
  {
    auto r = bind(listening_socket, (const struct sockaddr *)&addr,
                  sizeof(struct sockaddr));

    if (0 > r) {
      C_ERROR("bind at ", this->get_addr(), ":", this->get_port(),
              " failed :", strerror(errno));
      return;
    }
  }

  {
    auto r = listen(this->listening_socket, 128);
    if (-1 == r) {
      C_ERROR("Listen failed : ", strerror(errno));
      return;
    }
  }

  {
    // +1 due to listening socket in this->fds[0]
    this->fds = (struct pollfd *)malloc((this->get_max_client() + 1) *
                                        sizeof(*this->fds));
    if (this->fds == nullptr) {
      C_ERROR("Malloc failed for fds size asked is ",
              (this->get_max_client() + 1) * sizeof(*this->fds));
      this->main_disconnect();
      return;
    }
  }

  {
    this->buff = (char *)malloc(sizeof(char) * this->get_max_request_size());
    if (this->buff == nullptr) {
      this->main_disconnect();
      C_ERROR("malloc failled for buff");
    }
  }

  {
    this->fds[0].fd = this->listening_socket;
    this->fds[0].events = POLLIN | POLLERR | POLLHUP;
    this->fds[0].revents = 0;
    this->i_fds = 1; // listening socket
  }
}

void Http_server_in::main_disconnect() {
  Link::main_disconnect();
  if (this->listening_socket != -1) {
    close(this->listening_socket);
    this->listening_socket = -1;
  }

  if (this->fds != nullptr) {
    for (int i = 1; i < this->i_fds; i++) {
      close(this->fds[i].fd);
    }
    free(this->fds);
    this->fds = nullptr;
  }
  this->pending_requests.clear();

  free(this->buff);
  this->buff = nullptr;
}

// one connect
void Http_server_in::one_connect(CompoMe::Require_helper &p_r,
                                 CompoMe::String p_key) {}

void Http_server_in::one_connect(CompoMe::Interface &p_i,
                                 CompoMe::String p_key) {}

// one disconnect
void Http_server_in::one_disconnect(CompoMe::Require_helper &p_r,
                                    CompoMe::String p_key) {}

void Http_server_in::one_disconnect(CompoMe::Interface &p_i,
                                    CompoMe::String p_key) {}

} // namespace Posix

} // namespace CompoMe

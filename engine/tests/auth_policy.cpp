// Unit checks for the engine's token file parsing and handshake comparison.
#include "output.h"

#include <cassert>
#include <string>
#include <vector>

using liquiflow::check_auth_line;
using liquiflow::parse_auth_tokens;

int main() {
  const std::string a(32, 'a');
  const std::string b = "mock-token-b-" + std::string(40, 'b');
  std::vector<std::string> tokens;
  std::string err;

  // Comments, blank lines and CRLF are ignored; both rotation tokens load.
  assert(parse_auth_tokens("# current\n" + a + "\r\n\n# next\n" + b + "\n", tokens, &err));
  assert((tokens == std::vector<std::string>{a, b}));

  // Fail closed, and never echo token text in the error.
  assert(!parse_auth_tokens("", tokens, &err) && tokens.empty());
  assert(!parse_auth_tokens("# only a comment\n", tokens, &err));
  assert(!parse_auth_tokens(a + "\nshort\n", tokens, &err) && tokens.empty());
  assert(err.find("line 2") != std::string::npos && err.find("short") == std::string::npos);
  assert(!parse_auth_tokens(" " + a + "\n", tokens, &err));          // leading space
  assert(!parse_auth_tokens(std::string(257, 'x'), tokens, &err));   // too long
  assert(parse_auth_tokens(std::string(256, 'x'), tokens, &err));    // no final newline

  tokens = {a, b};
  assert(check_auth_line("AUTH " + a, tokens) == nullptr);
  assert(check_auth_line("AUTH " + b + "\r", tokens) == nullptr);
  assert(std::string(check_auth_line("AUTH " + a + "x", tokens)).find("invalid token") != std::string::npos);
  assert(std::string(check_auth_line("AUTH " + a.substr(1), tokens)).find("invalid token") != std::string::npos);
  assert(std::string(check_auth_line("AUTH ", tokens)).find("missing token") != std::string::npos);
  assert(std::string(check_auth_line("", tokens)).find("malformed") != std::string::npos);
  assert(std::string(check_auth_line("auth " + a, tokens)).find("malformed") != std::string::npos);
  assert(std::string(check_auth_line(a, tokens)).find("malformed") != std::string::npos);
  assert(check_auth_line("AUTH " + a, {}) != nullptr);
  return 0;
}

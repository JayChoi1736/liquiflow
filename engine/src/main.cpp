#include "app.h"

int main(int argc, char** argv) {
  liquiflow::IdFileSystem files;
  liquiflow::System system;
  system.id_files = &files;
  return liquiflow::run_app(argc, argv, system);
}

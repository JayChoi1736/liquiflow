# Third-party notices

liquiflow distributes the third-party software listed below. Its license text
is reproduced in full under `licenses/`. liquiflow's own code is under the MIT
license in `LICENSE`; that license does not cover the software below.

## Liquibook

- Used in: `liquiflow-engine` (the C++ engine). Liquibook is a header-only
  library compiled into the engine binary. The Go binaries (`liquiflow`,
  `lfbench`, `lfbridge`) do not contain it.
- Source: fork https://github.com/JayChoi1736/liquibook of the upstream
  Liquibook repository (https://github.com/enewhuis/liquibook), included as the
  `third_party/liquibook` submodule.
- Pinned commit: b7749807ad2466521fe616e242968666ed7cd002
- Modifications: the fork is modified. Commit b7749807 changes how resting
  orders are looked up by price (`std::multimap::lower_bound` instead of
  `find`), so cancel and replace find orders queued behind others at the same
  price.
- Copyright: Liquibook's copyright belongs to its copyright holders as stated
  in its license. liquiflow claims no copyright or authorship of the Liquibook
  code.
- License: [`licenses/liquibook.txt`](licenses/liquibook.txt), a byte-for-byte
  copy of `license.txt` at the pinned commit, reproduced below.

```text
Copyright (c) 2012, 2013 Object Computing, Inc. All rights reserved.

Liquibook is a licensed product, is protected by copyright, and is distributed under the following terms:

Liquibook is an open source implementation of a limit order book matching engine, developed and copyrighted by Object Computing Incorporated (OCI). 

Since Liquibook is open source and free of licensing fees, you are free to use, modify, and distribute the source code, as long as you include this copyright statement.

In particular, you can use Liquibook to build proprietary software and are under no obligation to redistribute any of your source code that is built using Liquibook. Note however, that you may not do anything to the Liquibook code, such as copyrighting it yourself or claiming authorship of the Liquibook code, that will prevent Liquibook from being distributed freely using an open source development model.

Redistribution and use in source and binary forms, with or without modification, are permitted provided that the following conditions are met:

* Redistributions of source code must retain the above copyright notice, this list of conditions and the following disclaimer.
* Redistributions in binary form must reproduce the above copyright notice, this list of conditions and the following disclaimer in the documentation and/or other materials provided with the distribution.
* Neither the name of Object Computing, Inc. nor the names of its contributors may be used to endorse or promote products derived from this software without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED.

IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
```

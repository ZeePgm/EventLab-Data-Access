# Source and licenses

The EventLab model core is derived from HBF-EventLab, with upstream baseline `c8f06ff2aaf056b1fb6977d936c8a1f99b988ab9`. The SSD data lifecycle and controlled GPU access implementation in this repository derive from migration snapshot `1fd138d09267bbc281711f9c3bb8564744be0f20`. This standalone distribution reorganizes its build, documentation and verification inputs. [Upstream HBF-EventLab](https://github.com/sjtu-epcc/HBF-EventLab) · [Apache License 2.0](LICENSE)

The original real-GPU frontend and overlay contributions come from ZeePgm/RealGPUAcess_v0 at `41b9f736164c8517c35aaafb6743a803bf656257`. The source integration records the project maintainer's authorization to redistribute these contributions under Apache-2.0. [Frontend license](integrations/real_gpu/LICENSE)

The CUDA multiply fixture used by the PTX regression is derived from ggml/llama.cpp. The upstream MIT copyright and permission notice is included alongside the frontend. [Fixture source](integrations/real_gpu/adapters/llama_cpp/weights_weight_mul.cu) · [MIT license](integrations/real_gpu/third_party/llama.cpp/LICENSE)

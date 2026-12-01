`gateway.coap_allow_insecure_network` allows the CoAP gateway to bind an address that is not a loopback address. The default is `false`: the kernel refuses to start when `gateway.coap_bind` names such an address.

CoAP uses plain UDP. Login passwords, connectionless credentials and session tokens are readable by any host that can see the traffic. Set this value to `true` only on a trusted network, for example a private device network behind a firewall. A protected transport (CoAP over DTLS) is planned after the MVP.

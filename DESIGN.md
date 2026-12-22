Interconnect's design aims at providing a framework for bridging the interaction between applications, systems and devices, local and remote alike, by constructing services that act as protocols in their own right, without relying on other protocols as underlying carriers. Interconnect is in some sense a **meta-protocol**, a protocol that defines protocols.

> **Note**: The design details apply to the reference implementation in **Rust**. Implementations in other languages may diverge according to the capabilities and limitations of the implementation language.

## Architecture and general design approach

Interconnect defines the concept of "component" as the basic unit of composition at the implementation level.

Interconnect's design utilizes a **meta-system** that uses `server` as a universal abstraction to describe its model of composition. According to this **meta-system**, the software is a network and the hardware is a network, and all components on all levels are `servers`.

From design perspective, components are **viewed** as **micro-servers** offering **services** that can be static, dynamic, local and remote.

Interconnect defines its own conceptual **computing architecture** with a **control and coordination** core component that routes instructions to **specialized** processing elements and coordinates the interaction between them.

Interconnect defines the concept of **process** as an encapsulation of computational operations. A process as a concept is similar to the concept of **function**. Each process has a **logical model/specifications** and an **implementation** that conforms to the model.

Interconnect defines the concept of **session** as **stateful** and **awaitable** (async) group of processes/functions. Interconnect's concept of sessions is similar to the concept of **threads**.

From design perspective, interconnect's sessions/threads are **heterogeneous**. Each session at the service-level is a group of **heterogeneous** sessions/threads at the **hardware-level**. Data can be **shared** and **passed** between the **hardware-level** sessions/threads transparently following the **ownership model**, and all hardware-level sessions can be "joined" on the same stack.

In simple terms, interconnect's model of computation is organized around **services**, and each instance of the service is a **heterogeneous session**, which consists of awaitable **hardware-sessions**.

Interconnect's model defines **two** types of memory, a **working memory**, and an **archival memory**. The working memory stores the data required for an active processing session(s), including the session's state, while the archival memory is concerned with the long-term storage of data regardless of its relevance to the active session(s). Each processing element can have a **private** working memory local to its structure, and all processing elements share a **publicly accessible** working memory at different levels of locality.

Interconnect's model contrasts with the dominant **CPU-centric** model. The **CPU-centric** model is essentially divided into two parts, the **CPU** and the **I/O** devices. The CPU-centric model was designed to perform **all** computations on the **CPU**, and the **I/O** devices were supposed to **supply** the CPU with user-input for processing and as an output-targets to handle the processed data. Over the years, the same model was used to attach **specialized** processing elements such as GPUs, TPUs, encryption engines, media encoders/decoders..etc. The result is a bizarre and complicated model that is excessively **inefficient** and **unsafe**.

Interconnect's model considers all devices to be **processors** that shall expose their micro-operations/instructions to **compilers** directly instead of relying on intermediate mechanisms like the **device-driver** via the so-called **operating systems**. Interconnect's model views the need for an operating systems (e.g. kernels like linux, NT, XNU ..etc.) as strong sign of **design defects** in general with some exceptions like implementing some management facilities as **privileged** software. These exceptions are refereed to as the **operating-extensions**, because they are considered as a way to **extend** the hardware-capabilities, but **not** as an **architectural necessity**.

The following rust-like code helps with better understanding the model from programming perspective:

```rust

use tensor::Tensor;

// Globals are local to the service's instance and shared between all of its sessions.
const GLOBAL_VALUE: u8 = 2;

// Device-specific instructions will be generated.
process add(a: u8, b: u8) -> u8 {
    a + b
}

session main() {
    // Definition of some interconnect's data.
    let a: u8 = 1;
    let b: u8 = 2;
    
    // Session is closure-like type that acts as a processor's/device's context.
    // 
    // All calls inside a session must execute operations supported by that processor/device.
    // 
    // Device-specific operations/instruction-set are transparent to compilers.
    // 
    // Ideally, awaiting is coordinated by the hardware (more on the the extension-framework later).
    // 
    // A compile-error will be emitted if the processor doesn't support the operation(s).
    // 
    // Compilers would have full visibility of all operations and transformations, and 
    // will be able to optimize across the board, or more accurately, across the chip(s)!.
    let generic_alu_session = processors::general::session();

    let generic_alu_result = generic_alu_session {
        // Data moved to this session.
        let result = add(a , b);
        result * GLOBAL_VALUE
    }.await

    let gpu_session = processors::gpu::session();

    let gpu_result = gpu_session {
        // All calls will use the processor's native operations, in sense that,
        // memory allocation and initialization may be done on the device-local working memory, or
        // if it is small, the device will request a block from the main working memory.
        let tensor = Tensor::from_slice([2, 3, 1], &[1, 2, 3, 4, 5, 6]);
        tensor * generic_alu_result
    }.await

    // The same mechanism applies to all available processors: data-types which can be passed either as owned or as references to device-specific sessions.

    // All sessions are terminated here.
}

```

Interconnect doesn't recognize the concept of "data structures" as independent entities in programming, and rejects the definition of programs as "algorithms + data structures".

Data structures are **algorithmic** entities **by necessity**. Understanding data structures as algorithm-agnostic is **major fallacy**, and implies misunderstanding of the concept of algorithm itself, because organizing storage is **part** of implementing a solution (algorithm) to a problem.

Data structures are viewed as **storage schemes** related to particular algorithms, and those algorithms could be a set of other smaller algorithms. We usually refer to common schemes like hashmaps or linked lists as "data structures", but they are **algorithms** that require a **storage scheme**, and **can** be used in "larger" algorithms for the sake of the **reuse**, with whatever accompanied **tradeoffs** regarding strict fitness and efficient integration.

Within the context of this project, the concept of "data structure" – if used – refers strictly to the **representation of data** in memory, or in other words, how the **data is structured** in memory.

Components are encapsulation of algorithms at the implementation level.

Interconnect's design favors variety of optimized components over common ones with complex configurations in general.
Diversity with optimized internals and simple setup is considered a better strategy than uniformity with wide set of configuration options.

Interconnect's design is layered with modular components where each layer has specific responsibilities, allowing flexible composition without sacrificing coherence and efficiency.

These layers are typically combined and orchestrated by role-based components like client and server that specify the requirements in order to make these layers work well together as a single whole.

Interconnect's **main** layers are from upper to lower:

**Service Layer**:
Service layer serves constructing of user-defined messages and processing of received user-defined messages.

Interconnect's services are designed to be stateful when needed with the ability to manage their own sessions.

**Transaction Layer**: 
Transaction layer adds and interprets the control metadata of the passed messages and performs dispatch via the transport components. 

Moreover, it implements the machinery to safely and correctly encode and decode the **defined message** for the **target method**.

By default, messages are passed carrying borrowed data, and get returned after receiving carrying borrowed data.

Thanks to the custom-layout and strict alignment rules, all types in a message can be accessed borrowed without conversion to owned types and with the lifetime-bound as the only restriction applied, something that would be very limited, not possible or recklessly unsafe in the "naïve" common world of encoding and decoding out there.

However, received messages allow conversion to owned types when borrowing can be restrictive.

**Transport Layer**:
Transport components implement the actual mechanics of delivering data from I/O devices to decoders, and from encoders to I/O devices.

Transport components are viewed **and** implemented as transport protocols in their own right, where each implementation has its own specifications and semantics for establishing connections.

From design perspective, the underlying device, technology or networking stack used by the transport model is considered implementation detail, because it doesn't play role in its identity as a transport type.

Transport models will not be identified as IP, UDS or something else, because these are just internals, even if they are mentions in the documentation. For instance two transport models may utilize IP, but they might have very different features and with different protocol for establishing connections.

Moreover, I/O abstractions are somehow "clunky" and a major source of bugs and inefficiency, because they tell too little about the underlying mechanics with a lot of redundant buffering and data-copying in the chain.

The implementation of transport components aims at abstracting the underlying I/O mechanisms with high level of transparency about the allocation details and buffering strategy.

Each transport model offers optimizations and tradeoffs for particular use-case.

Designing and implementing transport models is an **essential** part of the project, where new transport components may get
added.

## Data exchange
Interconnect's unit of exchange is "message".

Messages are exchanged in binary format with **untagged** data representation.

The reason for not using tags is that these add unnecessary overhead to storage and transmission, and they complicate the layout of the message, which is designed for zero-copy direct access.

Many people usually refer to **tagged representations** as **"self-describing"**, but there is no such thing as "self-describing" in computing. Nothing is **describable** or **meaningful** in itself without using a proper decoder.

So instead of wasting processing power on decoding tags and constructing intermediate types which **hopefully** can be converted successfully to native types, Interconnect decodes and validates the content of the message, and makes the content usable directly without conversion.

Interconnect defines its own data model that describes the Interconnect's core types and their representation and the layout of messages.

Interoperability is achieved by adhering to the ABI (Application Binary Interface).

Interconnect requires native implementation of its type-system and its associated components like encoders and decoders 
in order to send and receive messages that conform to its data model.

The native implementation of the type-system and other support components like the transport components and the endpoints' 
implementations are referred to as the "runtime library".

The runtime-library provides components to construct a compliant implementation of Interconnect.

The specifications and the details of the data model are described in-depth in [SPECS](SPECS.md) file and updated regularly.

Moreover, Interconnect defines a declarative language which is referred to as "Service Definition Language (SDL)", and provides toolchain like compiler and code-generation backends for generating integrated endpoints that conform to the service's definition.

The SDL and its toolchain are an **usability and safety** option for making use of Interconnect in a highly automated manner.

The architecture of the compiler and other details related to the toolchain are not published yet.

## Async, concurrency and parallelism

Within the context of this project, these terms are understood as defined:

- Async: An event-based execution model, where the control flow can switch to a notification broker,
  instead of continuously checking the availability of a resource.
  This term could be viewed as a "language-abuse" to describe a non-blocking, "cooperative" execution model,
  but it is commonly used out there, so this project assigns the above definition to it only.

- Concurrency: An execution model, where multiple instructions' streams **may** take place at the same time.
  Concurrency can be truly parallel by utilizing multiple processing elements at the same time, or partial by means of sharing
  a processing element in time-slices (context switching).

- Parallelism: The ability of a particular system to operate multiple instances of its processing elements at the same time.

Concurrency and parallelism are synonymous within the context of this project, because the programming model
must assume parallelism to enure sound access to data stores and the proper data transformation.

Interconnect utilizes "async" for implementing its data-flow model, because this model is inherently "async", 
or the other way around, "async" has by-definition a data-flow execution model.

## Error handling and panic policy

From design perspective (many implementations are still more or less "prototypes"):

- Everything that can fail at runtime has to return an error.

- Everything that is not expected to fail at runtime should crash the process when it does.

The panic-policy is to abort. The reasons for adopting abort instead of unwinding are: 
- Unwinding has a very high overhead (if not carefully/manually optimized).
- Maintaining the conceptual clarity of the control-flow.
- It is very difficult to reliably know the state of the memory after panic (E.g. Many "UnwindSafe" data structures will leak resource).
- Unwinding complicates the design of components (e.g. Panic tracking fields/flags, think std::sync::poison, which will "poison" the entire codebase with checks).

Theoretically, unwinding can be used for implementing a very efficient error handling strategy, by means of reducing error checks in each call-frame and carefully designed "catch-points" in the call chain, but this model is less flexible and very tricky to setup and maintain properly, especially across refactorings. 

On the other hand, forcing abort simplifies the implementation of components, yields a very lean machine code and enables a lot of optimization opportunities to the compiler, which would eliminate a lot of overhead, a strategy by far the more practical and reliable choice to consider.

Interconnect's design differentiates between control-flow errors and error-reporting with two separate types:
- Constrained error-type.
- Reporter instance providing access to the reporting subsystem.

Returned errors serve **informing** the calling context which path to take after an error has been encountered, 
with enough information to serve as **branching flags**.

Error-reporting is performed via a reporting subsystem exposed via a reporting-component, that produces reports with certain structure and format. Depending on the reporting-component used, reporting can add a non-trivial overhead to the system if utilized without careful consideration, therefore reporting is considered a privileged capability that shall be given transparently.

## Memory management

Memory management is a **major** performance and stability factor.

The common approach in this regard is to let components allocate memory unconstrained on-demand at multiple places via the global general-purpose allocator, and to deallocate that memory when the work with it ends. This common approach is very flexible but it is inefficient in terms of performance, and can lead to high memory fragmentation.

From design perspective, memory is considered a **service**, provisioned via **memory servers**.

Components ask for memory from an explicitly passed memory server that may provide a block of memory which can be accessed, shared and managed as **protocoled service**. Each component or layer can define its own requirements in terms of protocols required to access that memory.

The core idea is to enable sharing and reusability of the same acquired memory across components and layers as much as possible.

Interconnect's design is **centered** around memory subsystems and their implementation for various cases is an **essential** part of the project.

## Resource management

Interconnect treats resource-management as separated concept from memory-management. Memory management is usually concerned with the dynamics of acquiring and releasing storage-blocks, and the related safety concepts like the **temporal, spatial, type/representation safety**.

Resource management is concerned with the creation, destruction and **lifetime's association** between components.

While usually mentioned in the context of **temporal memory-safety**, Interconnect extends the concept of **lifetime** beyond this context, which means that certain components can't be created before a full destruction of some other components, and certain components can be used only as associated components during the lifetime of other components. 

This might sound like a bias, but nothing could be more **silly** than defining safety in terms of **temporal and spatial memory-safety**, without taking into account the **lifetime association** among other things like **effects** and their **annotations** and **tracking** via proper **effect-systems**, just to name some **basic properties** of **safety**.

## Security

Security is **marginal** and subject to the required margin and the cost of performance and complexity.

Security considerations are part of the core design and they are taken into account on all levels.

Interconnect's design defines three categories of security:

- **Transport security**: Securing the communication via encrypted channels that protect **confidentiality** and **integrity**.

  Securing the transport is the responsibility of the transport components and it is subject to each implementation and its defined threat-model.

  The security of transport is **independent** from other security procedures. Static secrets are **prohibited** from being used as keys to secure a transport session.

  Static secrets can be used for identity verification and access control, but **never** to secure a transport session.

  All key-exchange protocols **must** deploy perfect forward secrecy algorithms using **ephemeral** key-materials.
  
- **Identity verification**: Verification process of valid **identity** as proof of trusted origin.

  Identification helps peers to make sure they are communicating with what they are expecting as peer.

  When using secure transport, identity-exchange **must** take place **after** establishing secure connection. 
  Secure transport protocols **must** never implement identity-exchange as part of their establishing phase.

  Verification of valid identities is the responsibility of components that are referred to as identity-providers. 

- **Access control**: Enabling operations according to adequate privileges.

  Access control is the responsibility of the service implementation.

  This can be achieved **without** any special protocol-level support, especially that Interconnect's services are designed
  as **stateful servers** that require explicit termination. 
  
  The defined service-methods are accessible via session's instances returned by the service instance, and they **can** operate in full awareness of the connected peer, if the service-implementation takes advantage of this feature. If the service doesn't need access control, it can return peer-agnostic sessions without any added overhead. That is to say that there is no fixed cost, and
  the runtime cost is always relative to what is being used.
  
  For example, the service can be defined with authentication methods as the following:

  ```rust
  service ProtectedService {
    // Explicit authentication call.
    // Since services are stateful, the service will keep this stored until logout,
    // or until dropping the connection (variety of policies may apply).
    login(LoginMessage): LoginResult;

    // Explicit logout, although logout can be executed automatically when dropping connections. 
    logout();

    // This call is open to all peers and doesn't require authentication. 
    unprotected_call(): ResultA;

    // This call requires authentication and possibly authorization.
    // Without active login, it returns error to signal the necessity of authentication first.
    // With active login but lack of privileges, it returns also an error.
    protected_call(): ResultB;
  }
  ```

  The above example achieves the goal efficiently without baking special metadata into each message, and without any clunky middleware like interceptors.

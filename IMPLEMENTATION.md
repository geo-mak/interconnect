## Reference implementation

The reference implementation of Interconnect is in `Rust`.

Rust as a choice was not a random choice or out of hype, this decision has been taken with carful considerations of key points:

- Control over memory layout and memory access.

- Control over the lifecycle (No GC).

- Control over referencing and moving (No language-dictated value-types and reference-types).

- Statically (AOT) compiled code with static typing and high level of optimization (No VM).

While other languages like C/C++ satisfy these requirements, they carry a decades-long baggage and they lack the syntactic constructs to track referencing/aliasing and to constrain mutable referencing, so they fell out of the choice very quickly. Other languages in this league satisfy these requirements but they lack many of Rust's syntactic constraints besides stability.

Rust in many ways not a new language, but its unique position lies in baking all of these stuff in a coherent and an elegant language, with very successful execution uppon ideas.

Programming languages are different obviously, but the differentiation standard has not yet been well established in the industry.

Many programming language has advantages and disadvantages for certain things in particular, but the industry could do itself a great service and save a lot of time and money if it puts languages in 4 categories like the following:

- Experimental languages: PL-theories' playground.

- Research languages: Used mainly in labs for rapid prototyping and testing.

- Domain-specific languages: Used for specific tasks at small scale (think queries or scripting).

- **Engineering** languages: Meant to implement **production** systems.

Without going into the details of specific languages, most common languages with GC and VM have their roots in the second category, in **research**, with **Lisp** and **Smalltalk** as direct inspiration. Because of this I would like to elaborate on what went wrong here:

- VM (Bytecode Interpreter): In both Lisp and Smalltalk, the VM carried the "the future hardware emulated" ethos where the VM was either a **microcode** loaded into the processor or a **hardware** implementation or semi-implementation of the language itself later. None of these language promoted the idea of "write once run anywhere", where the VM is a software-based "third" platform on top of "abstracted" hardware and OS platforms respectively. Both languages were betting on hardware implementation of their semantics.

  > "One final comment. Hardware is really just software crystallized early. It is there to make program schemes run as efficiently as possible. But far too often the hardware has been presented as a given and it is up to software designers to make it appear reasonable. This has caused low-level techniques and excessive optimization to hold back progress in program design. As Bob Barton used to say: "Systems programmers are high priests of a low cult".<br><br>One way to think about progress in software is that a lot of it has been about finding ways to late-bind, then waging campaigns to convince manufacturers to build the ideas into hardware. Early hardware had wired programs and parameters; random access memory was a scheme to late-bind them. Looping and indexing used to be done by address modification in storage; index registers were a way to late-bind. Over the years software designers have found ways to late-bind the locations of computations—this led to base/bounds registers, segment relocation, page MMUs, migratory processes, and so forth."
  >
  > — Kay, A. C. (1993). *The early history of Smalltalk*. *ACM SIGPLAN Notices, 28*(3), 69–95. https://doi.org/10.1145/154766.155364
  >
  > More "human-readable" version: https://worrydream.com/EarlyHistoryOfSmalltalk/

  More recent view to this approach [here](https://youtu.be/V_Vn5rz6hL0?t=5423).

  So the **virtual** machine is supposed to be (more or less) **materialized** as an actual machine. Running applications and systems on top of such "VM" means adding an **emulation layer** to each instance without reasonable objective justification, at least to me, I don't see the point.
  
  There are flawed narratives floating around for a while to "justify" this "miss-take" (Our minds are cleaver at this, especially if we have some investments there!), one of them is "portability". Now, the "portability" narrative is flawed because "portability" doesn't exist practically. This approach assumes that the target-specific "VM" already installed on the user's machine with the right version, often forcing the user to install the "VM" with the required version in order to make use of the deployment package, leading to a crappy user experience and "VM-bloat" on the target machine. Shipping the "VM" with package contradicts the narrative entirely. In the case of servers, the hypothesized "portability" makes no sense whatsoever, because the target is already known and the entire workflow is automated anyway.

  Another flawed narrative is machine-dependent optimization, which is to say that the "VM" is capable or doing optimizations specific to the machine it runs on. The first problem is that the "VM" does this at the **wrong time**, when the code is being executed. The second problem is that it can't do much because it can't afford complex analysis of the entire codebase (naïve cute patchy optimizations of hot paths ..etc). The third problem is that this mechanism is profile-guided not a special advantage, pretty much the same what ahead-of-time compilers do, but compilers have **major** advantages like operating at the **right time**, the **compile-time**, and doing sophisticated analysis and **verification** before the deployment package ever reaches the user. 
  
  There is an interesting view on the topic from Simon Jones [here](https://youtu.be/xcB_LF3cdqw?t=1003).

  The last point worth mentioning here is that hardware is not **free** or **cheap**, it still cost **time**, **space** and **energy**.
  Bloating the hardware with features that the compilers should take care of in the first place is a waste of space, energy and **precious time**, **run time**. What can be done at compile time **MUST** be done at compile time, leaving the physics for better things to accommodate and handle.

- Garbage collector: Both Lisp and Smalltalk employed GC, but again, both languages were "lab" languages. Lisp was born at an AI-lab and Smalltalk was born at PARC for experimenting with UI and dynamic environments (Smalltalk is a language-environment combination actually without OS and it is the origin of the concept of **IDE**, because the **execution** environment **is** itself a **development** environment with integrated versioning system, that is to say that changes are reflected in the running system, live. [More details from the creators](https://www.youtube.com/watch?v=PaOMiNku1_M)). 

  Even in that context, the attitude was similar to VM in sense that, if GC is needed, it shall be a implemented in hardware.

  Objectively speaking, GC is **bug** not a feature, it is a crude and primitive approach to automatic cleanup, and I don't know why it has been **romanticized** instead of being **criticized** all these years in the industrial and academic circles and without active effort to make better mechanisms given that, even before Rust, **Ada** (A serious **engineering language**, from serious designers!) had automatic cleanup **without** GC **decades** ago.

- Object-Oriented Programming: Writing all of this, I presume I am already in middle of the hornets' nest, so some elaboration here would not make it worse! This topic is a little bit complicated from historical perspective, but the term has been coined by **Dr. Alan Kay** inspired by Sketchpad, Simula and the biological cells on our bodies in the late 1960s to describe a new programming model based on "objects" as units of composition.

  These entities that are referred to as "objects" are supposed to:
    - hide their states (Encapsulation).
    - hide their implementation (Polymorphism).
    - adopt properties and "behavior" from other objects (Inheritance).
    - invoke "behavior" on other objects via "sending messages" (Dynamic dispatch).
    - operate in dynamic environment (Late-binding)

  Later definition according to Dr. Kay came to be:
  > "OOP to me means only messaging, local retention and protection and hiding of state-process, and extreme late-binding of all things. It can be done in Smalltalk and in LISP. There are possibly other systems in which this is possible, but I'm not aware of them."
  >
  > ["Dr. Alan Kay on the Meaning of “Object-Oriented Programming”"](https://www.purl.org/stefan_ram/pub/doc_kay_oop_en). Purl.org. 23 July 2003.
  
  More details about the original concept [here](https://www.youtube.com/watch?v=QjJaFG63Hlo&t=464s).

  Now, common languages known as object-oriented (e.g C++, Java, C#) **allegedly** have diverged from this definition and presented a static model that did not take the "messaging" part into account. This "messaging" part remains an opaque description though, because in all implementations it is a **plain procedure call**, regardless of how the right procedure to invoke is determined. Moreover, this "messaging" part is required to be **non-commanding** in some sense, which is also an opaque requirement without specific meaning. So I am not sure how the "messaging" part has been ignored, and in what sense.

  For the sake of making this short, one of the most common feature of the OOP model is **inheritance**, which establishes a hierarchy of "objects" that share data (state) and behavior (methods). 
  
  **Inheritance** as a **prominent** feature of the OOP as known in the wild is poisonous to me, it is a single worst idea ever introduced to the programming world, it complicates the implementation, adds ambiguity, shares states with a possibly very large chain with very strict regime of "initialization".

  Since each language that "claims" to be object-oriented implements it differently, it is hard to speak about efficiency in general, but in the case of e.g. Java/C# it is inefficient and adds VTable-lookup overhead for no objective reason. Python, Ruby & Co do hash-lookup at runtime with method resolution order (MRO) (classes basically hashmaps).

  Both **dynamism** and **late-binding** are useful **options**, but I don't see why they must be a universally enforced language-level regime. From engineering perspective, there is no objective reason to **force** dynamism on types uniformly without giving the user a choice. "Polymorphism" is better served by parameterizing with static substitution for both safety and performance (energy). Rust's **trait-system** solves the problem with very clean and efficient way, leaving choosing the dynamic aspects to the user where required.

  **Programming** is **communication** with dual duty, communicating the intent to the machine and to other humans reading the code. A sane modern programming language shall not conform to **any** paradigm, it should incorporates ideas that help **fulfilling** its duty as an efficient communicator with the hardware, and as a clear and detailed descriptor of the intent.

- Dynamic Typing: Dynamic typing was a way to avoid having a **poor** type-system in the way by tagging types and checking their conformance at runtime, a problem which is to a large extend irrelevant today where type-systems have advanced inference and conformance-checking. This can still be done when needed, but it is rather the extreme **exception** than the rule though.

The point of mentioning this little piece of a very ancient history is that, on one hand tinkering and research lean toward flexibility and ignore control and efficiency, on the other hand the modern heterogeneous hardware relies on very sophisticated compilation techniques with a lot of analysis and transformations on multiple levels to deliver performance.

I would say that most common languages with GC and "VM" didn't offer tradeoffs, they simply missed the historical context and the design-assumptions and preconditions, and have been pushed by aggressive marketing (think Sun and its Java), especially to places where they supposed to be very **critical** of this "deceptive" simplicity like universities and engineering institutes.

Bringing languages of this category to the engineering space means scalability-limits of what future improvement to that codebase can be done besides hardware-related costs and above all **energy**.

One important way to look at this from **engineering perspective** is that simplifying programming was seen as an improvement in terms of reducing the cognitive-load and maintainability of the code. Higher-level languages with minimal syntax were viewed by many as a way to free "programmers" from the burden of too many details, and to reduce the size of the codebase. So in short, "very high-level" programming models are viewed as an answer to safety and complexity. The problem is that – practically – the higher a language goes, the more "specialized" it becomes. Practically, there is **no way** to do "very high-level" programming model without ending up limiting its coverage, all while requiring an "escape hatch" to regain control and implement/reimplement things anyway. 

The **closest** examples of such "very high-level" general purpose programming schemes are functional programming and the **so-called** logic programming. Functional programming in its **strict definition** abstracts control flow by higher-order functions and recursion, and prevents mutating state, which makes it both, inefficient and useless in its **strict form**. That is not to say that the landscape of functional programming is uninteresting, on the contrary, actually it is very interesting as a research area, especially around the type systems among other things, but none of these interesting stuff are inherent to the model. Logic programming on the other hand views computation as "controlled deduction", and it has its root in relational databases and knowledge bases. Logic programming models programming as defining predicates that are evaluated as queries/goals via **inference engines**. The last attempt to make logic programming a mainstream programming model was the so-called ["Fifth Generation Computer Systems"](https://en.wikipedia.org/wiki/Fifth_Generation_Computer_Systems), which was a failure. There is an interesting paper on its failure [here](https://www.sciencedirect.com/science/article/pii/S0167642317301235?fr=RR-2&ref=pdf_download&rr=a0bb9b983a3c362f).

There were other **attempts** too, like **"Intentional Programming"** by ["Intentional Software"](https://en.wikipedia.org/wiki/Intentional_Software). Another attempt was the **STEPS project** by Viewpoints Research Institute, where one part of the project has developed a meta-compiler to generate compilers of different DSLs to minimize the amount of required written code, although this has resulted in a very complicated setup of DSLs and compilation chain. Another part of the STEPS project has **suggested** a general-purpose and unified declarative programming scheme using **semantic specs** and relying on multiple interacting semantic components called **cooperative solvers** to figure out the most suitable **control schemes** that conform to the specs and generate the machine code. 

Without going deep into the details of the mentioned examples, the common idea is trying to hide the control imperatives behind higher-level declarative expressions at the language-level, which gives the programming system **total control** over the mapping to lower-level control schemes, and eventually to machine code, with basic assumption that the system is **able** to map the declarative expressions to **suitable** lower-level control schemes, and such assumption is **historically** proven to be wrong.

Programming's methodologies are still influenced by abstract and overly simplistic models that are far from the actual **engineering/technological** demands, with weird "scientific claims" in engineering area! For instance, the "computer" is an **engineering artifact**, how come there can be something like **computer science**? Do these computer "scientists" truly understand science, and what the scientific inquiry is supposed to address and come up with? Don't get upset very quickly, I am just asking so you can take your time fabricating an answer if you are still unconvinced that there can't exist something such as **computer science** ever!

Anyway, the beauty of the "imperative" code as we know it is that it is a sort of the "middle ground" between declarative semantic schemas and the actual machine code, and this gives it an immense power in expressing higher level logic of different domains with very high level of flexibility regarding the control aspect (we let compilers generate the machine code after all). So in practical terms, higher "levelness" is better served with components and tools provided by libraries and frameworks for encapsulating the "control" details and aiding development using a unified "hierarchal" programming model based on fine-grained control as its core **accessible** model, which can be encapsulated in "higher" level components that represent the higher level semantics (macros can be helpful..sometimes!).

**LLM-based** coding-agents are of no real use beyond what can be **afforded to be wrong**, because they don't have **semantic**, **deterministic** and **bounded** models. Besides their inefficiency, there is no guarantee of a correct interpretation of the intent or functional **correctness** or **safety** in the generated code. Moreover, an agent with **100%** agency operates with **0%** safety. Languages with strong and static type-systems (like **Rust**) will not add any meaningful safety, because as long the agent has full agency, it can **edit and fake** the implementation, and nothing but **manual review** can detect violations and bad code, especially that if the generated code enters the territory of **UB**, even extensive and sophisticated tests will fail to detect problems. **Manual review** of generated code is a very tedious and expensive job because it involves digging into piles of untrusted, usually not well structured code with a lot of prose in it. Because the problem of trust is **recursive** and applies to all automated reviews with coding-agents, in the end an extensive manual review is **inevitable**. Formal verification verifies the **model** not the implementation, it models the case using a formal language and verifies its logical coherence, but most problems are in the implementation and a lot of them emerge during refactoring sessions.

This opinion on **LLM-based** coding-agents is not motivated by conflict of interest or the lack of experience, because until recently I was a heavy-user of coding-agents, and I have tested various models for various use-cases extensively without noise or hype, because I am not that kind of person in general, I am not a person of noise or hype, and albeit stylish I dislike trends and fashion, especially in technology. Moreover, in **2023** I have designed an enterprise-class architecture with **LLM-based** agents for large-scale automation and reporting and I have developed frameworks and protocols for large-scale systematic data-collection and documentation to **ground** automated responses in a highly automated and self-monitored system. I have done all of this at a time when LLM-vendors (notably OpenAI) were concerned with an **exceptionally stupid idea**, which is to deploy chat-bots as sort of **knowledge-bases** that rely on their training-data for generating answers.

If we look back at the human history, we will notice that technology is an **essential** part of it. Technology is the single reason we are the dominant animals on earth and a major part of our freedom in sense that it is a major empowerment against natural forces and processes that lead to human decay and destruction. But, if we take a closer look at the historical technological artifacts, we will notice that they provide basic properties we naturally don't have like **precision**, **speed**, and **reliability**, just to name few. For example, signs and discrete sounds are less precise, so we invented languages, and our memory is unreliable so we invented writing, and even math geniuses can be very slow and can easily make calculation's mistakes, so we invented calculators..etc. The fundamental problem with LLMs is that languages are an **expression** of thinking but **not its essence** and the fact that LLMs are mere **stochastic models** of tokenized words (not even language-models!) means they have **no reliability**. In terms of **speed** and **efficiency** they are horribly slow! The speed is due to a large compute-power deployed for their operations.

The core idea here is that humans do make mistakes, and they are in many ways inconsistent and slow, not because of some sort of deficiencies, but because they are creative **living entities**, not **optimized tools**, and that's why they invent, make and optimize tools! There is nothing that can represent a massive **anthropological ignorance** and be far from being **anthropic** than making "tools" that have all the problems the humans have!

When people say that LLMs write **"good"** code, what do they mean here? is it "good" like in **good coffee** or **good salad**, or something that must be **correct**? Are these people aware of cars and airplanes, traffic lights, traffic-control systems, trains, hospitals and medical devices, power networks, dams, factories, facility-management systems, early-warning systems, e-governance..etc, like what is their **level of understanding** of software, some useless web-service with some charts?

Now, I am not suggesting that there is no utility to LLMs in general, and in coding specifically. In general, this utility can't exceed being a stochastic **parser** and **search** tool. In case of coding, this utility is extremely low, because it is much **faster** and **safer** to write what I want the way I want **directly**.

I would argue that people who don't want to write code anymore should not be **forced** to, and they should be free to **move on** and do something else in their lives! Moreover, there is a lot to explore in terms of **simplifying programming** for people who don't want to care about the implementation's details e.g a framework that exposes high-level APIs or DSL for achieving certain things, or a **specs-language** that compiles to plain rust and uses **solvers** alongside common libraries and frameworks for generating safe and deterministic implementation-code. So these example are two sane ways of simplifying programming computers without being **retarded**.

While many would argue that we might need much stronger method than **correlation** for making "AI", I would argue that we need to drop this **childish** idea of making **intelligence** no matter how we frame it, **artificial intelligence** or **super intelligence** or whatever, because it is a stupid and meaningless verbalistic game. We also need an urgent departure from the **pathological** culture of overpromising and underdelivering and scamming with expensive **sci-fi shows** without real products and services. Computing technology and automation shall target **specific problems** with **specific** and **optimized** solutions based on **strict**, **clear** and **detailed** **modeling** and **design**, not **hodgepodge** mixers and cheap hacks.

Another important way to look at this from **organizational perspective** is that a lot of this language - and tools business has to do with an emerged conflict between two groups, the domain experts and the "computer" people.

"computer people" are viewed usually by many traditional organizations (almost the majority) as "necessary evil", with "computer people" being perceived as unapproachable, on the other hand computer people usually view domain experts as complicated archaic bureaucrats with weird rules. Depending on the organization, these views could be milder or even more extreme.

Over the years, this gave birth to three main patterns that **repeat** in waves every once in a while. The first pattern is to dump down programming by providing very "high level" languages as an attempt to make the "end-user" developer (e.g. OOP/Smalltalk, "Low-Code", visual programming with blocks, scripting DSLs, the current lousy attempt with LLMs), then marketing people and their disclosed and **undisclosed** **agents and influencers** jump in to preach the new "era" of making software. The other pattern is to expect developers to have deep domain expertise. The third pattern is to have intermediaries like having people translating between both groups in some way (UML, BPMN, ..etc).

While thinking **computationally** is about modeling processes and activities, making a piece of software is an act of **engineering** a **machine**, a **software-machine** that **implements** and **serves** processes and activities. Such act of **engineering** requires sophisticated facilities that enables higher level of **control** and the construction of **custom components** which are able to take full advantage of the underling hardware, with maximum efficiency as a response to the scale and serving around the clock and overall cost of that.

In short, the "mess" we are in is by and large because we haven't figured out a proper organization for making use of computing and constructing computing systems which **require** the involvement and the collaboration of different expertise with different perspectives. Computing is still an ad-hoc, afterthought, patchwork-driven part of modern organizations who are very fragile and vulnerable to "rosy" claims.

Computers are everywhere, but not computing! Organizations have not yet organized themselves properly around "computing". Computers are still being wired as add-hoc convenient "paper-simulators" instead of being an agent with proper modeling of processes as computational processes, with established healthy culture of collaboration and integrating expertise, instead of the wild-west of ad-hoc tools and standards where everybody does his own thing alienated and alienating others.

Rust satisfies the **minimum requirements** for **engineering** activities in sense that, while it is **not** inherently **safe** and **efficient**, and safety and efficiency depend on the **coding details**, its utilization of the **ownership model** and the control and the static analysis of **lifetime**, alongside its syntactic constraints regarding **effects** give it a unique advantage to be used to implement the reference implementation.

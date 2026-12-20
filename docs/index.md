---
layout: home

hero:
  name: FairMQ
  text: Fair job queues on Valkey
  tagline: One customer with 10,000 jobs never holds back the one with a single job. Ordered per conversation, rate-limited per group, in a few hundred lines of TypeScript and Lua.
  image:
    light: /assets/brand/mark-light.svg
    dark: /assets/brand/mark-dark.svg
    alt: FairMQ
  actions:
    - theme: brand
      text: Get started
      link: /overview
    - theme: alt
      text: Going to production
      link: /production
    - theme: alt
      text: GitHub
      link: https://github.com/serafimqwe/fairmq

features:
  - title: Fair rotation between groups
    details: The group that has waited longest is served first. A tenant's backlog never starves the others.
  - title: Order per subgroup
    details: In ordered mode each subgroup — a conversation, an account — has one item in flight at a time, in arrival order, across any number of processes.
  - title: Rate limit at admission
    details: A token bucket per group, changeable at runtime. claim only hands out what the bucket admits, so workers never take a job just to put it back.
  - title: At-least-once, with owners
    details: Leases with owner tokens, batched renewal, and a reaper that returns or drops the jobs of a dead worker. Every operation is one atomic Lua script.
---

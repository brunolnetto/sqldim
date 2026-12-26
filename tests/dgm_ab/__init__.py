"""Protocol of the DGM Analytical Benchmark, DGM-AB (issue #201, AB-01).

* :mod:`tests.dgm_ab.schema` — the format of a case and of a report, the
  outcomes and the verdict of a case;
* :mod:`tests.dgm_ab.capabilities` — the capability matrix, as data: what the
  specification asks, what the runtime does, and the cases each row needs;
* :mod:`tests.dgm_ab.evidence` — checks that a section, a rule or a piece of
  evidence named by the matrix exists and says what the matrix says;
* :mod:`tests.dgm_ab.page` — renders the tables of
  ``docs/reference/dgm-benchmark.md``, where the protocol is written.
* :mod:`tests.dgm_ab.oracle` — the rules of the specification, in the standard
  library only;
* :mod:`tests.dgm_ab.sem_cases` and :mod:`tests.dgm_ab.corpus` — the cases of the
  SEM track, and the file they are published in;
* :mod:`tests.dgm_ab.sem_runtime` and :mod:`tests.dgm_ab.run` — how ``sqldim`` is
  asked, and the recorded run.

The realistic dataset (#204) and the cases of DIS and NL (#206) do not exist yet.
"""

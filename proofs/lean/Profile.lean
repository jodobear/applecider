import Profile.Spec

namespace Profile

theorem wins_policy (a b : Rank) : wins a b = true ↔ Better a b := by
  unfold wins Better
  split <;> simp_all <;> omega

theorem equal_keeps (a : Rank) : wins a a = false := by simp [wins]

theorem newer_wins (a b : Rank) (h : b.time < a.time) : wins a b = true := by
  simp [wins, h]

theorem lower_id_wins (a b : Rank) (ht : a.time = b.time) (hi : a.id < b.id) :
    wins a b = true := by
  simp [wins, ht, hi]

theorem atLeast_refl (a : Rank) : AtLeast a a := by simp [AtLeast]

theorem atLeast_trans (a b c : Rank) (h : AtLeast a b) (k : AtLeast b c) :
    AtLeast a c := by unfold AtLeast at *; omega

theorem atLeast_antisymm (a b : Rank) (h : AtLeast a b) (k : AtLeast b a) : a = b := by
  unfold AtLeast at *
  have ht : a.time = b.time := by omega
  have hi : a.id = b.id := by omega
  cases a; cases b; simp_all

theorem select_best (xs : List Rank) : Best xs (select xs) := by
  induction xs with
  | nil => rfl
  | cons a xs ih =>
    simp only [select]
    cases h : select xs with
    | none =>
      simp only [h, Best] at ih
      subst xs
      simp [offer, Best, AtLeast]
    | some w =>
      simp only [h, Best] at ih
      simp only [offer]
      split
      next hw =>
        have hab := (wins_policy a w).mp hw
        have haw : AtLeast a w := by unfold Better at hab; unfold AtLeast; omega
        simp only [Best, List.mem_cons]
        exact ⟨Or.inl True.intro, fun x hx => hx.elim (fun e => e ▸ atLeast_refl a)
          (fun hx => atLeast_trans a w x haw (ih.2 x hx))⟩
      next hw =>
        have hn : ¬ Better a w := by simpa [wins_policy] using hw
        have hwa : AtLeast w a := by unfold Better at hn; unfold AtLeast; omega
        simp only [Best, List.mem_cons]
        exact ⟨Or.inr ih.1, fun x hx => hx.elim (fun e => e ▸ hwa) (ih.2 x)⟩

theorem best_unique (xs : List Rank) (a b : Option Rank)
    (ha : Best xs a) (hb : Best xs b) : a = b := by
  cases a with
  | none => cases b <;> simp_all [Best]
  | some a =>
    cases b with
    | none => simp_all [Best]
    | some b => exact congrArg some (atLeast_antisymm a b (ha.2 b hb.1) (hb.2 a ha.1))

theorem arrival_order (xs ys : List Rank) (h : ∀ x, x ∈ xs ↔ x ∈ ys) :
    select xs = select ys := by
  apply best_unique xs _ _ (select_best xs)
  have hb := select_best ys
  cases ho : select ys with
  | none =>
    simp only [ho, Best] at hb
    subst ys
    simp only [Best]
    apply List.eq_nil_iff_forall_not_mem.mpr
    intro x hx
    simpa using (h x).mp hx
  | some b =>
    simp only [ho, Best] at hb
    exact ⟨(h b).mpr hb.1, fun x hx => hb.2 x ((h x).mp hx)⟩

-- Chronological offers use the same result as the recursive selector.
theorem fold_prefix (xs history : List Rank) :
    xs.foldl offer (select history) = select (history ++ xs) := by
  induction xs generalizing history with
  | nil => simp
  | cons a xs ih =>
    simp only [List.foldl_cons]
    change xs.foldl offer (select (a :: history)) = _
    rw [ih]
    apply arrival_order
    intro x
    simp only [List.mem_append, List.mem_cons]
    constructor
    · intro h; rcases h with (h | h) | h
      · exact Or.inr (Or.inl h)
      · exact Or.inl h
      · exact Or.inr (Or.inr h)
    · intro h; rcases h with h | (h | h)
      · exact Or.inl (Or.inr h)
      · exact Or.inl (Or.inl h)
      · exact Or.inr h

theorem finite_offers (xs : List Rank) : Best xs (xs.foldl offer none) := by
  have h := fold_prefix xs []
  simp only [select, List.nil_append] at h
  rw [h]
  exact select_best xs

theorem duplicate_offer (a : Rank) : offer (some a) a = some a := by
  simp [offer, equal_keeps]

theorem duplicate_history (a : Rank) (xs : List Rank) :
    select (a :: a :: xs) = select (a :: xs) := by
  apply arrival_order
  intro x
  simp only [List.mem_cons]
  constructor
  · intro h; rcases h with h | h | h <;> simp_all
  · intro h; rcases h with h | h <;> simp_all

-- Concrete independent policy witnesses, including timestamp priority over ID.
theorem tie_witness : wins ⟨42, 1⟩ ⟨42, 2⟩ = true := by decide
theorem equality_witness : wins ⟨42, 1⟩ ⟨42, 1⟩ = false := by decide
theorem timestamp_witness : wins ⟨43, 2⟩ ⟨42, 1⟩ = true := by decide

-- Deliberate reversed tie comparator has a concrete counterexample.

theorem negative_control :
    ¬ (∀ a b, reversedWins a b = true ↔ Better a b) := by
  intro h
  have bad := (h ⟨42, 1⟩ ⟨42, 2⟩).mpr (by unfold Better; decide)
  contradiction

#print axioms wins_policy
#print axioms equal_keeps
#print axioms newer_wins
#print axioms lower_id_wins
#print axioms select_best
#print axioms arrival_order
#print axioms fold_prefix
#print axioms finite_offers
#print axioms duplicate_offer
#print axioms duplicate_history
#print axioms tie_witness
#print axioms equality_witness
#print axioms timestamp_witness
#print axioms negative_control
end Profile

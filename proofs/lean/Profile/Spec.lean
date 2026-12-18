import Profile.Model

namespace Profile

-- Independent policy and finite-history postcondition.
def Better (a b : Rank) : Prop :=
  b.time < a.time ∨ (a.time = b.time ∧ a.id < b.id)

def AtLeast (a b : Rank) : Prop :=
  b.time < a.time ∨ (a.time = b.time ∧ a.id ≤ b.id)

def Best (xs : List Rank) (out : Option Rank) : Prop :=
  match out with
  | none => xs = []
  | some w => w ∈ xs ∧ ∀ x ∈ xs, AtLeast w x

end Profile

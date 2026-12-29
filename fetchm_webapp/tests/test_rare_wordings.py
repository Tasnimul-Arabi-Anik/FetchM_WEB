import unittest

from rare_wordings import ILLNESSES, sample_of
from second_test_corrections import better_host
from final_labels import KNOWN_SAMPLES
import rare_wordings


def sample(source, group):
    return sample_of({"Isolation Source": source, "Source_Category_SD": group})


class RareWordingTests(unittest.TestCase):
    def test_every_label_is_one_of_ours(self):
        used = {label for table in rare_wordings._BY_GROUP.values() for _, label in table} | {right for _, _, right in rare_wordings.WORDS_IN_NAMES if right}
        self.assertEqual(used - set(KNOWN_SAMPLES), set())

    def test_shortened_foreign_and_misspelled_specimens(self):
        for source, group, label in (
            ("puss", "Human", "pus/abscess material"), ("Bronko-alveol lavage", "Human", "bronchoalveolar lavage fluid"), ("central line", "Human", "medical device/catheter"), ("lijntip", "Human", "medical device/catheter"),
            ("JP drainage", "Human", "body fluid/aspirate (not specified)"), ("Cecalsow", "Animal", "cecal content"), ("cattle hide", "Animal", "skin specimen"), ("sandstone", "Natural environment", "rock/mineral"), ("oat silage", "Plant", "animal feed"),
        ):
            self.assertEqual(sample(source, group), label, source)

    def test_places_people_and_living_things_stay_empty(self):
        for source, group in (("hip", "Human"), ("mosquito colony", "Human"), ("food poisoning", "Human"), ("cell line", "Human"), ("patient", "Human"), ("hot spring", "Natural environment"), ("whole fly", "Animal"), ("river", "Natural environment")):
            self.assertEqual(sample(source, group), "", source)

    def test_a_given_label_is_never_replaced(self):
        self.assertEqual(sample_of({"Isolation Source": "puss", "Source_Category_SD": "Human", "Sample_Type_SD": "blood"}), "")

    def test_illness_names(self):
        found = lambda text: {label for pattern, label in ILLNESSES if pattern.search(text)}
        self.assertEqual(found("calf scours"), {"diarrheal disease"})
        self.assertEqual(found("herpes zoster neuralgia"), {"herpes zoster"})
        self.assertEqual(found("follow up"), set())

    def test_better_hosts(self):
        self.assertEqual(better_host({"Isolation Source": "buffalo calf"}, "Bos taurus"), "Bubalus bubalis")
        self.assertEqual(better_host({"Isolation Source": "calf"}, "Bos taurus"), "")


if __name__ == "__main__":
    unittest.main()
